//! Object storage that speaks as much of the S3 protocol as Iceberg tables need, for tests.

use std::collections::{HashMap, HashSet};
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
            .and(warp::header::headers_cloned())
            .and(warp::body::bytes());
        let route = request.map(
            move |method: Method, path: FullPath, headers: HeaderMap, body: Bytes| {
                let range = headers.get("range").map(|range| range.to_str().unwrap());
                let mut state = served.lock().unwrap();
                state.reply(&method, path.as_str(), range, body)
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

    /// Data files that were read since the last call.
    pub fn take_data_reads(&self) -> HashSet<String> {
        let mut reads = std::mem::take(&mut self.state.lock().unwrap().reads);
        reads.retain(|file| file.ends_with(".parquet"));
        reads
    }
}

impl State {
    fn reply(
        &mut self,
        method: &Method,
        path: &str,
        range: Option<&str>,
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
        let Some(content) = self.files.get(path) else {
            return reply(StatusCode::NOT_FOUND, Bytes::new());
        };
        if *method == Method::HEAD {
            let response = Response::builder().header("content-length", content.len());
            return response.body(Bytes::new()).unwrap();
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
