//! Object storage that speaks as much of the S3 protocol as Iceberg tables need, for tests.

use std::collections::{HashMap, HashSet};
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::{Arc, Mutex};
use warp::http::{HeaderMap, Method, Response, StatusCode};
use warp::hyper::body::Bytes;
use warp::path::FullPath;
use warp::Filter;

#[derive(Default)]
struct State {
    files: HashMap<String, Bytes>,
    /// Files that were read.
    reads: HashSet<String>,
    /// Files that are replaced by another one once someone reads them.
    replacements: HashMap<String, (String, Bytes)>,
    /// The same, but this many reads still get the old content.
    later_replacements: HashMap<String, (usize, Bytes)>,
}

pub struct S3Server {
    state: Arc<Mutex<State>>,
    url: String,
}

impl S3Server {
    /// Stops with the runtime of the test.
    pub fn start() -> Self {
        let state = Arc::new(Mutex::new(State::default()));
        let served = state.clone();
        let request = warp::method()
            .and(warp::path::full())
            .and(warp::query::<HashMap<String, String>>())
            .and(warp::header::headers_cloned())
            .and(warp::body::bytes());
        let route = request.map(
            move |method: Method,
                  path: FullPath,
                  query: HashMap<String, String>,
                  headers: HeaderMap,
                  body: Bytes| {
                let range = headers.get("range").map(|range| range.to_str().unwrap());
                let mut state = served.lock().unwrap();
                let path = decode(path.as_str());
                if query.contains_key("list-type") {
                    let is_recursive = !query.contains_key("delimiter");
                    return state.list(&path, &query["prefix"], is_recursive);
                }
                let etag = headers.get("if-match").map(|etag| etag.to_str().unwrap());
                state.reply(&method, &path, range, etag, body)
            },
        );
        let (address, serving) = warp::serve(route).bind_ephemeral(([127, 0, 0, 1], 0));
        tokio::spawn(serving);
        Self {
            state,
            url: format!("http://{}", address),
        }
    }

    /// Options of a source whose tables are here.
    pub fn options(&self) -> String {
        let options = [
            ("endpoint", self.url.as_str()),
            ("region", "us-east-1"),
            ("access-key-id", "id"),
            ("secret-access-key", "secret"),
            ("path-style-access", "true"),
        ];
        let options = options.map(|(name, value)| format!("\"s3.{}\" = '{}'", name, value));
        options.join(", ")
    }

    /// Writes a file. `path` starts with the bucket.
    pub fn put(&self, path: &str, content: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        state.files.insert(format!("/{}", path), content.into());
    }

    pub fn delete(&self, path: &str) {
        let mut state = self.state.lock().unwrap();
        state.files.remove(&format!("/{}", path)).unwrap();
    }

    /// Deletes a file when someone reads it, and writes another one.
    pub fn replace_on_read(&self, path: &str, by: &str, content: Vec<u8>) {
        let by = (format!("/{}", by), content.into());
        let mut state = self.state.lock().unwrap();
        state.replacements.insert(format!("/{}", path), by);
    }

    /// Replaces the content of a file after `reads` parts of it were read.
    pub fn replace_after_reads(&self, path: &str, reads: usize, content: Vec<u8>) {
        let mut state = self.state.lock().unwrap();
        let path = format!("/{}", path);
        state
            .later_replacements
            .insert(path, (reads, content.into()));
    }

    /// Data files that were read since the last call.
    pub fn take_data_reads(&self) -> HashSet<String> {
        let mut reads = std::mem::take(&mut self.state.lock().unwrap().reads);
        reads.retain(|file| file.ends_with(".parquet"));
        reads
    }
}

/// Clients write some characters of a path as `%` and two hexadecimal digits.
fn decode(path: &str) -> String {
    let mut parts = path.split('%');
    let mut decoded = parts.next().unwrap().as_bytes().to_vec();
    for part in parts {
        decoded.push(u8::from_str_radix(&part[..2], 16).unwrap());
        decoded.extend(&part.as_bytes()[2..]);
    }
    String::from_utf8(decoded).unwrap()
}

fn etag_of(content: &Bytes) -> String {
    let mut hasher = DefaultHasher::new();
    content.hash(&mut hasher);
    format!("\"{:x}\"", hasher.finish())
}

impl State {
    fn list(&self, bucket: &str, prefix: &str, is_recursive: bool) -> Response<Bytes> {
        let bucket = format!("{}/", bucket.trim_end_matches('/'));
        let files = self.files.iter().filter_map(|(path, content)| {
            let key = path.strip_prefix(&bucket)?;
            let name = key.strip_prefix(prefix)?;
            (is_recursive || !name.contains('/')).then(|| {
                format!(
                    "<Contents><Key>{}</Key><LastModified>2026-01-01T00:00:00.000Z</LastModified>\
                     <ETag>{}</ETag><Size>{}</Size></Contents>",
                    key,
                    etag_of(content).replace('"', "&quot;"),
                    content.len()
                )
            })
        });
        let body = format!(
            "<ListBucketResult><IsTruncated>false</IsTruncated>{}</ListBucketResult>",
            files.collect::<String>()
        );
        Response::new(body.into())
    }

    fn reply(
        &mut self,
        method: &Method,
        path: &str,
        range: Option<&str>,
        etag: Option<&str>,
        body: Bytes,
    ) -> Response<Bytes> {
        let reply = |status: StatusCode, body: Bytes| {
            Response::builder().status(status).body(body).unwrap()
        };
        if *method == Method::PUT {
            self.files.insert(path.to_string(), body);
            return reply(StatusCode::OK, Bytes::new());
        }
        if *method == Method::DELETE {
            self.files.remove(path);
            return reply(StatusCode::NO_CONTENT, Bytes::new());
        }
        if *method == Method::GET {
            if let Some((other, content)) = self.replacements.remove(path) {
                self.files.remove(path);
                self.files.insert(other, content);
            }
        }
        let Some(content) = self.files.get(path).cloned() else {
            return reply(StatusCode::NOT_FOUND, Bytes::new());
        };
        let content = &content;
        if *method == Method::GET {
            if let Some((reads, _)) = self.later_replacements.get_mut(path) {
                *reads -= 1;
                if *reads == 0 {
                    let (_, later) = self.later_replacements.remove(path).unwrap();
                    self.files.insert(path.to_string(), later);
                }
            }
        }
        if *method == Method::HEAD {
            let response = Response::builder()
                .header("content-length", content.len())
                .header("etag", etag_of(content));
            return response.body(Bytes::new()).unwrap();
        }
        if etag.is_some_and(|etag| etag != etag_of(content)) {
            return reply(StatusCode::PRECONDITION_FAILED, Bytes::new());
        }
        self.reads.insert(path.to_string());
        let Some(range) = range else {
            return reply(StatusCode::OK, content.clone());
        };
        let (start, end) = range.trim_start_matches("bytes=").split_once('-').unwrap();
        let start = start.parse::<usize>().unwrap();
        let end = end.parse::<usize>().unwrap().min(content.len() - 1);
        let response = Response::builder()
            .status(StatusCode::PARTIAL_CONTENT)
            .header(
                "content-range",
                format!("bytes {}-{}/{}", start, end, content.len()),
            );
        response.body(content.slice(start..=end)).unwrap()
    }
}
