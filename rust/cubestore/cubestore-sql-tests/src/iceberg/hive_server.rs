//! A Hive Metastore that keeps its tables in memory, for tests. It answers the calls of the
//! Iceberg engine in Thrift's binary protocol and stores what it gets without knowing the fields
//! it has no use for.

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

type Struct = BTreeMap<i16, Value>;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum Value {
    Bool(bool),
    Byte(i8),
    I16(i16),
    I32(i32),
    I64(i64),
    /// Doubles too, which are only passed on.
    Double([u8; 8]),
    String(Vec<u8>),
    Struct(Struct),
    Map(u8, u8, Vec<(Value, Value)>),
    Set(u8, Vec<Value>),
    List(u8, Vec<Value>),
}

const STRING: u8 = 11;
const STRUCT: u8 = 12;

const CALL_REPLY: i32 = 2;
const CALL_EXCEPTION: i32 = 3;
const PROTOCOL_VERSION: i32 = 0x8001_0000_u32 as i32;

type Input = BufReader<TcpStream>;

async fn read_string(input: &mut Input) -> std::io::Result<Vec<u8>> {
    let mut bytes = vec![0; input.read_i32().await? as usize];
    input.read_exact(&mut bytes).await?;
    Ok(bytes)
}

async fn read_value(input: &mut Input, kind: u8) -> std::io::Result<Value> {
    Ok(match kind {
        2 => Value::Bool(input.read_u8().await? != 0),
        3 => Value::Byte(input.read_i8().await?),
        4 => {
            let mut bytes = [0; 8];
            input.read_exact(&mut bytes).await?;
            Value::Double(bytes)
        }
        6 => Value::I16(input.read_i16().await?),
        8 => Value::I32(input.read_i32().await?),
        10 => Value::I64(input.read_i64().await?),
        STRING => Value::String(read_string(input).await?),
        STRUCT => {
            let mut fields = Struct::new();
            loop {
                let kind = input.read_u8().await?;
                if kind == 0 {
                    return Ok(Value::Struct(fields));
                }
                let id = input.read_i16().await?;
                fields.insert(id, Box::pin(read_value(input, kind)).await?);
            }
        }
        13 => {
            let (keys, values) = (input.read_u8().await?, input.read_u8().await?);
            let mut entries = Vec::new();
            for _ in 0..input.read_i32().await? {
                let key = Box::pin(read_value(input, keys)).await?;
                entries.push((key, Box::pin(read_value(input, values)).await?));
            }
            Value::Map(keys, values, entries)
        }
        14 | 15 => {
            let items = input.read_u8().await?;
            let mut list = Vec::new();
            for _ in 0..input.read_i32().await? {
                list.push(Box::pin(read_value(input, items)).await?);
            }
            match kind {
                14 => Value::Set(items, list),
                _ => Value::List(items, list),
            }
        }
        x => panic!("Unknown Thrift type {}", x),
    })
}

impl Value {
    fn kind(&self) -> u8 {
        match self {
            Value::Bool(_) => 2,
            Value::Byte(_) => 3,
            Value::Double(_) => 4,
            Value::I16(_) => 6,
            Value::I32(_) => 8,
            Value::I64(_) => 10,
            Value::String(_) => STRING,
            Value::Struct(_) => STRUCT,
            Value::Map(..) => 13,
            Value::Set(..) => 14,
            Value::List(..) => 15,
        }
    }

    fn write(&self, output: &mut Vec<u8>) {
        match self {
            Value::Bool(v) => output.push(*v as u8),
            Value::Byte(v) => output.push(*v as u8),
            Value::Double(v) => output.extend(v),
            Value::I16(v) => output.extend(v.to_be_bytes()),
            Value::I32(v) => output.extend(v.to_be_bytes()),
            Value::I64(v) => output.extend(v.to_be_bytes()),
            Value::String(v) => {
                output.extend((v.len() as i32).to_be_bytes());
                output.extend(v);
            }
            Value::Struct(fields) => {
                for (id, value) in fields {
                    output.push(value.kind());
                    output.extend(id.to_be_bytes());
                    value.write(output);
                }
                output.push(0);
            }
            Value::Map(keys, values, entries) => {
                output.extend([*keys, *values]);
                output.extend((entries.len() as i32).to_be_bytes());
                for (key, value) in entries {
                    key.write(output);
                    value.write(output);
                }
            }
            Value::Set(items, list) | Value::List(items, list) => {
                output.push(*items);
                output.extend((list.len() as i32).to_be_bytes());
                list.iter().for_each(|value| value.write(output));
            }
        }
    }
}

fn string(value: impl AsRef<str>) -> Value {
    Value::String(value.as_ref().as_bytes().to_vec())
}

fn text(fields: &Struct, id: i16) -> String {
    match fields.get(&id) {
        Some(Value::String(value)) => String::from_utf8(value.clone()).unwrap(),
        x => panic!("Expected a string in field {}, got {:?}", id, x),
    }
}

fn inner(fields: &Struct, id: i16) -> Struct {
    match fields.get(&id) {
        Some(Value::Struct(value)) => value.clone(),
        x => panic!("Expected a struct in field {}, got {:?}", id, x),
    }
}

/// A parameter of a table.
fn parameter(table: &Struct, name: &str) -> Option<String> {
    let Some(Value::Map(_, _, parameters)) = table.get(&9) else {
        return None;
    };
    let value = parameters.iter().find(|(key, _)| *key == string(name));
    match value {
        Some((_, Value::String(value))) => Some(String::from_utf8(value.clone()).unwrap()),
        _ => None,
    }
}

fn set_parameter(table: &mut Struct, name: &str, value: &str) {
    take_parameter(table, name);
    if let Some(Value::Map(_, _, parameters)) = table.get_mut(&9) {
        parameters.push((string(name), string(value)));
    }
}

fn take_parameter(table: &mut Struct, name: &str) -> Option<String> {
    let value = parameter(table, name);
    if let Some(Value::Map(_, _, parameters)) = table.get_mut(&9) {
        parameters.retain(|(key, _)| *key != string(name));
    }
    value
}

/// An exception that a call declares: the number of its field and its message.
struct Failure(i16, String);

/// What a call returns. `None` is for methods that this version of Hive doesn't have.
type Reply = Option<Result<Option<Value>, Failure>>;

type TableKey = (String, String);

#[derive(Default)]
struct State {
    databases: BTreeMap<String, Struct>,
    tables: BTreeMap<TableKey, Struct>,
    /// By the names of the partitions.
    partitions: BTreeMap<TableKey, BTreeMap<String, Struct>>,
    /// Who holds a lock, and who waits for it.
    locks: Vec<(i64, TableKey)>,
    last_lock: i64,
    waits: usize,
    unlocked_changes: usize,
    is_overtaken: bool,
    /// Makes the metadata file of another commit that is based on the given one.
    follow: Option<Box<dyn FnOnce(&str) -> String + Send>>,
    /// What the holders of locks have said about themselves.
    agents: BTreeMap<i64, String>,
    /// Methods whose next call loses the connection, and if it does its work before.
    lost_calls: BTreeMap<String, bool>,
    repeated_calls: Vec<String>,
}

#[derive(Clone)]
pub struct HiveServer {
    state: Arc<Mutex<State>>,
    version: usize,
}

impl HiveServer {
    /// Serves on a free local port until the runtime stops. Returns the URI.
    pub async fn start(version: usize) -> (Self, String) {
        let server = Self {
            state: Arc::default(),
            version,
        };
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let uri = format!("thrift://{}", listener.local_addr().unwrap());
        let handler = server.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let handler = handler.clone();
                // Ends with an error when the client disconnects.
                tokio::spawn(async move { handler.serve(BufReader::new(stream)).await });
            }
        });
        (server, uri)
    }

    /// Changes of tables that were made without a lock.
    pub fn unlocked_changes(&self) -> usize {
        self.state.lock().unwrap().unlocked_changes
    }

    /// How many times someone had to wait for a lock.
    pub fn waits(&self) -> usize {
        self.state.lock().unwrap().waits
    }

    /// The next change without a lock finds that another one was faster.
    pub fn overtake_next(&self) {
        self.state.lock().unwrap().is_overtaken = true;
    }

    /// Right after the next change another engine makes one, with the metadata file that `follow`
    /// returns for the current one.
    pub fn follow_next(&self, follow: impl FnOnce(&str) -> String + Send + 'static) {
        self.state.lock().unwrap().follow = Some(Box::new(follow));
    }

    /// Another engine that has the lock commits to a table, with a metadata file as above.
    pub fn follow(&self, database: &str, table: &str, follow: impl FnOnce(&str) -> String) {
        let mut state = self.state.lock().unwrap();
        let key = (database.to_string(), table.to_string());
        let table = state.tables.get_mut(&key).unwrap();
        let current = parameter(table, "metadata_location").unwrap();
        set_parameter(table, "metadata_location", &follow(&current));
        set_parameter(table, "previous_metadata_location", &current);
    }

    /// The next call of a method gets no answer, whether `is_done` or not.
    pub fn lose_next(&self, method: &str, is_done: bool) {
        let mut state = self.state.lock().unwrap();
        state.lost_calls.insert(method.to_string(), is_done);
    }

    /// The next call of a method is made twice, as real ones do after an error of their database.
    pub fn repeat_next(&self, method: &str) {
        let mut state = self.state.lock().unwrap();
        state.repeated_calls.push(method.to_string());
    }

    pub fn held_locks(&self) -> usize {
        self.state.lock().unwrap().locks.len()
    }

    /// Releases the locks that nobody renews.
    pub fn expire_locks(&self) {
        self.state.lock().unwrap().locks.clear();
    }

    pub fn table_parameter(&self, database: &str, table: &str, name: &str) -> Option<String> {
        let state = self.state.lock().unwrap();
        let key = (database.to_string(), table.to_string());
        parameter(state.tables.get(&key)?, name)
    }

    /// Names and types of the columns that other engines see.
    pub fn columns(&self, database: &str, table: &str) -> Vec<(String, String)> {
        let state = self.state.lock().unwrap();
        let storage = inner(&state.tables[&(database.to_string(), table.to_string())], 7);
        let Some(Value::List(_, columns)) = storage.get(&1) else {
            return Vec::new();
        };
        let columns = columns.iter().map(|column| match column {
            Value::Struct(column) => (text(column, 1), text(column, 2)),
            x => panic!("Expected a column, got {:?}", x),
        });
        columns.collect()
    }

    pub fn remove_columns(&self, database: &str, table: &str) {
        let mut state = self.state.lock().unwrap();
        let key = (database.to_string(), table.to_string());
        if let Some(Value::Struct(storage)) = state.tables.get_mut(&key).unwrap().get_mut(&7) {
            storage.remove(&1);
        }
    }

    pub fn owner(&self, database: &str, table: &str) -> String {
        let state = self.state.lock().unwrap();
        text(&state.tables[&(database.to_string(), table.to_string())], 3)
    }

    /// Adds a table that isn't in the Iceberg format.
    pub fn add_other_table(&self, database: &str, table: &str) {
        let fields = Struct::from([(1, string(table)), (2, string(database))]);
        let key = (database.to_string(), table.to_string());
        self.state.lock().unwrap().tables.insert(key, fields);
    }

    /// Adds a table of files that others write, in the directory `location`.
    pub fn add_file_table(
        &self,
        name: &str,
        columns: &[(&str, &str)],
        partitions: &[(&str, &str)],
        format: &str,
        location: &str,
    ) {
        let (database, table) = name.split_once('.').unwrap();
        let list = |columns: &[(&str, &str)]| {
            let columns = columns.iter().map(|(name, kind)| {
                Value::Struct(Struct::from([(1, string(name)), (2, string(kind))]))
            });
            Value::List(STRUCT, columns.collect())
        };
        let storage = Struct::from([
            (1, list(columns)),
            (2, string(location)),
            (3, string(format)),
        ]);
        let fields = Struct::from([
            (1, string(table)),
            (2, string(database)),
            (7, Value::Struct(storage)),
            (8, list(partitions)),
            (12, string("EXTERNAL_TABLE")),
        ]);
        let key = (database.to_string(), table.to_string());
        self.state.lock().unwrap().tables.insert(key, fields);
    }

    /// Adds a partition by its name, such as `day=1/hour=2`, below the directory of its table.
    pub fn add_partition(&self, table: &str, name: &str, values: &[&str]) {
        let (database, table) = table.split_once('.').unwrap();
        let key = (database.to_string(), table.to_string());
        let mut state = self.state.lock().unwrap();
        let mut storage = inner(&state.tables[&key], 7);
        let location = format!("{}/{}", text(&storage, 2), name);
        storage.insert(2, string(location));
        let values = values.iter().map(string).collect();
        let partition = Struct::from([
            (1, Value::List(STRING, values)),
            (2, string(database)),
            (3, string(table)),
            (6, Value::Struct(storage)),
        ]);
        let partitions = state.partitions.entry(key).or_default();
        partitions.insert(name.to_string(), partition);
    }

    /// Takes the lock of a table, as another engine would, until it is released.
    pub fn lock(&self, database: &str, table: &str) -> i64 {
        let mut state = self.state.lock().unwrap();
        state.last_lock += 1;
        let id = state.last_lock;
        let key = (database.to_string(), table.to_string());
        state.locks.push((id, key));
        id
    }

    pub fn unlock(&self, id: i64) {
        let mut state = self.state.lock().unwrap();
        state.locks.retain(|(other, _)| *other != id);
    }

    async fn serve(&self, mut input: Input) -> std::io::Result<()> {
        loop {
            assert_eq!(input.read_i32().await? & !0xff, PROTOCOL_VERSION);
            let method = String::from_utf8(read_string(&mut input).await?).unwrap();
            let sequence = input.read_i32().await?;
            let Value::Struct(arguments) = read_value(&mut input, STRUCT).await? else {
                unreachable!()
            };
            let lost = self.state.lock().unwrap().lost_calls.remove(&method);
            if lost == Some(false) {
                return Ok(());
            }
            let mut repeated = {
                let mut state = self.state.lock().unwrap();
                let repeated = std::mem::take(&mut state.repeated_calls);
                repeated
                    .into_iter()
                    .partition::<Vec<_>, _>(|m| *m == method)
            };
            self.state
                .lock()
                .unwrap()
                .repeated_calls
                .append(&mut repeated.1);
            let mut reply = self.call(&method, &arguments);
            if !repeated.0.is_empty() {
                reply = self.call(&method, &arguments);
            }
            if lost == Some(true) {
                return Ok(());
            }
            let (kind, body) = match reply {
                Some(Ok(result)) => (CALL_REPLY, result.into_iter().map(|v| (0, v)).collect()),
                Some(Err(Failure(field, message))) => {
                    let exception = Value::Struct(Struct::from([(1, string(message))]));
                    (CALL_REPLY, Struct::from([(field, exception)]))
                }
                None => {
                    let message = string(format!("Invalid method name: '{}'", method));
                    let unknown_method = Value::I32(1);
                    let body = Struct::from([(1, message), (2, unknown_method)]);
                    (CALL_EXCEPTION, body)
                }
            };
            let mut output = Vec::new();
            output.extend((PROTOCOL_VERSION | kind).to_be_bytes());
            string(method).write(&mut output);
            output.extend(sequence.to_be_bytes());
            Value::Struct(body).write(&mut output);
            input.write_all(&output).await?;
        }
    }

    fn call(&self, method: &str, arguments: &Struct) -> Reply {
        let mut state = self.state.lock().unwrap();
        let key = |fields: &Struct, database: i16, table: i16| {
            // Hive has names in lower case only.
            let name = |id| text(fields, id).to_lowercase();
            (name(database), name(table))
        };
        let no_table = |key: &TableKey| format!("{}.{} table not found", key.0, key.1);
        let names = |names: Vec<&String>| {
            let names = names.into_iter().map(string).collect();
            Some(Ok(Some(Value::List(STRING, names))))
        };
        match method {
            "set_ugi" => Some(Ok(Some(Value::List(STRING, Vec::new())))),
            "get_all_databases" => names(state.databases.keys().collect()),
            "create_database" => {
                let database = inner(arguments, 1);
                let name = text(&database, 1);
                if state.databases.contains_key(&name) {
                    return Some(Err(Failure(1, format!("Database {} already exists", name))));
                }
                state.databases.insert(name, database);
                Some(Ok(None))
            }
            "get_database" => {
                let name = text(arguments, 1);
                let database = state.databases.get(&name).cloned();
                let database = database.map(|database| Some(Value::Struct(database)));
                Some(database.ok_or(Failure(1, format!("Database {} not found", name))))
            }
            "drop_database" => {
                let name = text(arguments, 1);
                if state.tables.keys().any(|(database, _)| *database == name) {
                    let message =
                        format!("Database {} is not empty. One or more tables exist.", name);
                    return Some(Err(Failure(2, message)));
                }
                state.databases.remove(&name);
                Some(Ok(None))
            }
            "get_all_tables" => {
                let database = text(arguments, 1);
                let tables = state.tables.keys().filter(|key| key.0 == database);
                names(tables.map(|key| &key.1).collect())
            }
            "get_table_objects_by_name" => {
                let database = text(arguments, 1);
                let Some(Value::List(_, names)) = arguments.get(&2) else {
                    panic!("Expected the names of tables")
                };
                let tables = state.tables.iter();
                let tables =
                    tables.filter(|(k, _)| k.0 == database && names.contains(&string(&k.1)));
                let tables = tables.map(|(_, table)| Value::Struct(table.clone()));
                Some(Ok(Some(Value::List(STRUCT, tables.collect()))))
            }
            "get_table_req" => {
                let key = key(&inner(arguments, 1), 1, 2);
                let table = state.tables.get(&key).cloned();
                let result = |table| Some(Value::Struct(Struct::from([(1, Value::Struct(table))])));
                Some(table.map(result).ok_or(Failure(2, no_table(&key))))
            }
            "get_partition_names" => {
                assert_eq!(arguments[&3], Value::I16(-1), "Not all partitions");
                let partitions = state.partitions.get(&key(arguments, 1, 2));
                names(partitions.into_iter().flat_map(|p| p.keys()).collect())
            }
            "get_partitions_by_names" => {
                let Some(Value::List(_, names)) = arguments.get(&3) else {
                    panic!("Expected the names of partitions")
                };
                let partitions = state.partitions.get(&key(arguments, 1, 2));
                let partitions = partitions.into_iter().flatten();
                let partitions = partitions.filter(|(name, _)| names.contains(&string(name)));
                let partitions = partitions.map(|(_, p)| Value::Struct(p.clone()));
                Some(Ok(Some(Value::List(STRUCT, partitions.collect()))))
            }
            "create_table" => {
                let table = inner(arguments, 1);
                let key = key(&table, 2, 1);
                if state.tables.contains_key(&key) {
                    return Some(Err(Failure(1, format!("Table {} already exists", key.1))));
                }
                state.tables.insert(key, table);
                Some(Ok(None))
            }
            "drop_table" => {
                let key = key(arguments, 1, 2);
                let dropped = state.tables.remove(&key);
                Some(dropped.map(|_| None).ok_or(Failure(1, no_table(&key))))
            }
            "alter_table" => {
                let key = key(arguments, 1, 2);
                let mut table = inner(arguments, 3);
                // Without it a real one lists all files of the table.
                assert!(
                    take_parameter(&mut table, "DO_NOT_UPDATE_STATS").is_some(),
                    "The metastore would update the statistics"
                );
                Some(state.alter(key, table, None))
            }
            "alter_table_req" if self.version >= 4 => {
                let request = inner(arguments, 1);
                let expected = request.contains_key(&10);
                let expected = expected.then(|| (text(&request, 10), text(&request, 11)));
                let key = key(&request, 2, 3);
                Some(state.alter(key, inner(&request, 4), expected))
            }
            "lock" => {
                let request = inner(arguments, 1);
                let Some(Value::List(_, components)) = request.get(&1) else {
                    panic!("Expected the parts of a lock")
                };
                let [Value::Struct(component)] = components.as_slice() else {
                    panic!("Expected one table in a lock")
                };
                assert_eq!(component[&1], Value::I32(3), "The lock is not exclusive");
                state.last_lock += 1;
                let id = state.last_lock;
                state.locks.push((id, key(component, 3, 4)));
                state.agents.insert(id, text(&request, 5));
                Some(Ok(Some(state.lock_response(id))))
            }
            "show_locks" => {
                let key = key(&inner(arguments, 1), 1, 2);
                let ids = state.locks.iter().filter(|(_, locked)| *locked == key);
                let ids = ids.map(|(id, _)| *id).collect::<Vec<_>>();
                let mut locks = Vec::new();
                for id in ids {
                    let Value::Struct(mut lock) = state.lock_response(id) else {
                        unreachable!()
                    };
                    let state_of_lock = lock.remove(&2).unwrap();
                    let agent = state.agents.get(&id).cloned().unwrap_or_default();
                    lock.extend([
                        (2, string(&key.0)),
                        (3, string(&key.1)),
                        (5, state_of_lock),
                        (6, Value::I32(3)),
                        (8, Value::I64(0)),
                        (10, string("user")),
                        (11, string("host")),
                        (13, string(agent)),
                    ]);
                    locks.push(Value::Struct(lock));
                }
                let locks = Value::List(STRUCT, locks);
                Some(Ok(Some(Value::Struct(Struct::from([(1, locks)])))))
            }
            "check_lock" => {
                let Some(Value::I64(id)) = inner(arguments, 1).remove(&1) else {
                    panic!("Expected the id of a lock")
                };
                Some(Ok(Some(state.lock_response(id))))
            }
            "unlock" => {
                let Some(Value::I64(id)) = inner(arguments, 1).remove(&1) else {
                    panic!("Expected the id of a lock")
                };
                state.locks.retain(|(other, _)| *other != id);
                Some(Ok(None))
            }
            _ => None,
        }
    }
}

impl State {
    fn lock_response(&mut self, id: i64) -> Value {
        const ACQUIRED: i32 = 1;
        const WAITING: i32 = 2;
        let key = self.locks.iter().find(|(other, _)| *other == id).unwrap();
        let first = self
            .locks
            .iter()
            .find(|(_, other)| *other == key.1)
            .unwrap();
        let is_first = first.0 == id;
        self.waits += !is_first as usize;
        let state = if is_first { ACQUIRED } else { WAITING };
        Value::Struct(Struct::from([(1, Value::I64(id)), (2, Value::I32(state))]))
    }

    fn alter(
        &mut self,
        key: TableKey,
        mut table: Struct,
        expected: Option<(String, String)>,
    ) -> Result<Option<Value>, Failure> {
        if !self.locks.iter().any(|(_, locked)| *locked == key) {
            self.unlocked_changes += 1;
        } else if expected.is_some() {
            // As with a real one that keeps its data in Derby.
            let message = "Comparisons between 'CLOB' and 'CLOB' are not supported";
            return Err(Failure(1, message.to_string()));
        }
        let Some(old) = self.tables.get(&key) else {
            return Err(Failure(1, format!("Table {} doesn't exist", key.1)));
        };
        if let Some((name, value)) = expected {
            if std::mem::take(&mut self.is_overtaken) || parameter(old, &name) != Some(value) {
                let message = format!(
                    "The table has been modified. The parameter value for key '{}' is different",
                    name
                );
                return Err(Failure(2, message));
            }
        }
        let new_key = (
            text(&table, 2).to_lowercase(),
            text(&table, 1).to_lowercase(),
        );
        if let Some(follow) = self.follow.take() {
            let current = parameter(&table, "metadata_location").unwrap();
            set_parameter(&mut table, "metadata_location", &follow(&current));
            set_parameter(&mut table, "previous_metadata_location", &current);
        }
        self.tables.remove(&key);
        self.tables.insert(new_key, table);
        Ok(None)
    }
}
