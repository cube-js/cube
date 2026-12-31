//! Kerberos for Hive Metastores, and identities for these and for HDFS.
//!
//! Uses the GSSAPI library of MIT Kerberos. It's loaded when a source needs it, so that Cube Store
//! is built and runs without it.

use crate::CubeError;
use hive_metastore::error::{AuthError, AuthErrorKind};
use hive_metastore::sasl::{Qop, SaslMechanismFactory, SaslSession, SaslSessionContext};
use libloading::Library;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::ffi::{c_char, c_int, c_void, CString};
use std::io::Write;
use std::ptr::{null, null_mut};
use std::sync::{Arc, LazyLock, OnceLock};
use tempfile::NamedTempFile;

type HiveResult<T> = Result<T, hive_metastore::Error>;

/// Who a source signs in as.
#[derive(Debug)]
pub struct Identity {
    /// Without it, the node signs in as whoever its own Kerberos settings name.
    explicit: Option<ExplicitIdentity>,
    /// The same for all identities with one cache, because two that get the first ticket at once
    /// would write to it at the same time.
    acquiring: Arc<Mutex<()>>,
}

/// Locks by the name of the cache, which is empty for the one of the node. They stay, like the caches.
static ACQUIRING: LazyLock<Mutex<HashMap<String, Arc<Mutex<()>>>>> = LazyLock::new(Mutex::default);

#[derive(Debug)]
struct ExplicitIdentity {
    principal: String,
    keytab: NamedTempFile,
    ticket_cache: String,
}

impl Identity {
    /// Takes the content of a keytab as base64, because files of the user aren't on the nodes.
    pub fn new(principal: Option<&str>, keytab: Option<&str>) -> Result<Self, String> {
        let explicit = match (principal, keytab) {
            (None, None) => None,
            (Some(principal), Some(keytab)) => Some(ExplicitIdentity::new(principal, keytab)?),
            _ => return Err("a principal and a keytab have to be set together".to_string()),
        };
        let cache = explicit.as_ref().map(|e| e.ticket_cache.clone());
        let acquiring = ACQUIRING
            .lock()
            .entry(cache.unwrap_or_default())
            .or_default()
            .clone();
        Ok(Self {
            explicit,
            acquiring,
        })
    }

    pub fn principal(&self) -> Option<&str> {
        Some(&self.explicit.as_ref()?.principal)
    }

    /// The path of the keytab file. It's there as long as the identity.
    pub fn keytab(&self) -> Option<String> {
        let keytab = self.explicit.as_ref()?.keytab.path();
        Some(keytab.to_string_lossy().into_owned())
    }

    pub fn ticket_cache(&self) -> Option<&str> {
        Some(&self.explicit.as_ref()?.ticket_cache)
    }

    /// Gets a ticket if there is no valid one, which can take a request to the Kerberos server.
    pub fn sign_in(&self) -> Result<(), CubeError> {
        self.credential().map(|_| ())
    }

    fn credential(&self) -> Result<Credential, CubeError> {
        let credential = {
            let _one = self.acquiring.lock();
            Credential::acquire(self.explicit.as_ref())
        };
        credential.map_err(|e| {
            CubeError::user(match self.principal() {
                Some(principal) => {
                    format!(
                        "Can't sign in to Kerberos as {} with the keytab that the source has: {}",
                        principal, e.message
                    )
                }
                None => format!(
                    "The node has no Kerberos identity of its own, and the source names none: {}",
                    e.message
                ),
            })
        })
    }
}

impl ExplicitIdentity {
    fn new(principal: &str, keytab: &str) -> Result<Self, String> {
        let content: String = keytab.split_whitespace().collect();
        let content = base64::decode(content).unwrap_or_default();
        // The version that all files of this kind start with.
        if !content.starts_with(&[5, 2]) && !content.starts_with(&[5, 1]) {
            return Err(
                "the keytab has to be the content of a keytab file, encoded as base64".into(),
            );
        }
        // The name is the same for the same identity, because these caches stay in memory until
        // the process ends.
        let mut digest = Sha256::new();
        digest.update((principal.len() as u64).to_le_bytes());
        digest.update(principal);
        digest.update(&content);
        let ticket_cache = format!("MEMORY:cubestore-{}", hex::encode(digest.finalize()));
        let write = || {
            // Only the user of this process can read it.
            let mut file = NamedTempFile::with_prefix("cubestore-keytab-")?;
            file.write_all(&content)?;
            Ok::<_, std::io::Error>(file)
        };
        Ok(Self {
            principal: principal.to_string(),
            keytab: write().map_err(|e| format!("unable to store the keytab: {}", e))?,
            ticket_cache,
        })
    }
}

/// Signs in to Hive Metastores as RFC 4752 says.
pub struct KerberosMechanism {
    identity: Arc<Identity>,
    /// The principal of the metastore. `_HOST` in it stands for the host of the connection.
    service: String,
}

impl KerberosMechanism {
    pub fn new(identity: Arc<Identity>, service: &str) -> Self {
        Self {
            identity,
            service: service.to_string(),
        }
    }
}

fn service_on_host(service: &str, host: &str) -> String {
    service.replace("_HOST", &host.trim_end_matches('.').to_ascii_lowercase())
}

impl SaslMechanismFactory for KerberosMechanism {
    fn mechanism_name(&self) -> &str {
        "GSSAPI"
    }

    fn identity(&self) -> String {
        format!("GSSAPI:{}", self.identity.principal().unwrap_or_default())
    }

    fn blocking_io(&self) -> bool {
        true
    }

    fn create_session(&self, context: &SaslSessionContext<'_>) -> HiveResult<Box<dyn SaslSession>> {
        let identity = AuthErrorKind::Identity;
        let service = service_on_host(&self.service, context.host());
        let credential = self.identity.credential();
        Ok(Box::new(Session {
            credential: credential.map_err(|e| AuthError::new(identity, e.message))?,
            target: Name::principal(&service).map_err(|e| e.into_hive(identity))?,
            service,
            context: Context(null_mut()),
            flags: 0,
            is_established: false,
            layer: None,
        }))
    }
}

/// The largest message that this side takes. The protocol has three bytes for it.
const MAX_MESSAGE: u32 = 0xff_ffff;

/// How messages are protected after signing in.
struct Layer {
    qop: Qop,
    max_plaintext: usize,
    max_protected: usize,
}

struct Session {
    credential: Credential,
    target: Name,
    service: String,
    context: Context,
    flags: u32,
    is_established: bool,
    layer: Option<Layer>,
}

fn refused(message: impl Into<String>) -> hive_metastore::Error {
    AuthError::new(AuthErrorKind::Negotiation, message).into()
}

impl Session {
    fn step(&mut self, token: Option<&[u8]>) -> HiveResult<Vec<u8>> {
        let (answer, is_established, flags) = self
            .context
            .step(&self.credential, &self.target, token)
            .map_err(|e| {
                refused(format!(
                    "Kerberos sign-in to {} failed: {}",
                    self.service, e.message
                ))
            })?;
        let has_proof = flags & MUTUAL != 0;
        if is_established && !has_proof {
            return Err(refused("The server didn't prove who it is"));
        }
        self.is_established = is_established;
        self.flags = flags;
        Ok(answer)
    }

    /// Answers the last message of the server, which offers ways to protect the connection.
    fn choose_layer(&mut self, offer: &[u8]) -> HiveResult<Vec<u8>> {
        let error = |e: GssError| e.into_hive(AuthErrorKind::Negotiation);
        let (offer, _) = self.context.unwrap(offer).map_err(error)?;
        let (qop, max_protected) = choose_qop(&offer, self.flags)?;
        let mut answer = vec![qop_bit(qop)];
        let mut layer = Layer {
            qop,
            max_plaintext: usize::MAX,
            max_protected: usize::MAX,
        };
        if qop == Qop::Auth {
            answer.extend([0; 3]);
        } else {
            let is_encrypted = qop == Qop::AuthConf;
            let max_plaintext = self.context.max_plaintext(is_encrypted, max_protected);
            layer.max_plaintext = max_plaintext.map_err(error)? as usize;
            layer.max_protected = max_protected as usize;
            answer.extend(&MAX_MESSAGE.to_be_bytes()[1..]);
        }
        // Never encrypted, because the server doesn't know the choice yet.
        let answer = self.context.wrap(false, &answer).map_err(error)?;
        self.layer = Some(layer);
        Ok(answer)
    }

    fn protection(&self) -> HiveResult<Qop> {
        self.negotiated_qop().and_then(|qop| match qop {
            Qop::Auth => Err(AuthError::new(
                AuthErrorKind::MessageProtection,
                "The connection has no protection of messages",
            )
            .into()),
            qop => Ok(qop),
        })
    }
}

fn qop_bit(qop: Qop) -> u8 {
    match qop {
        Qop::AuthConf => 4,
        Qop::AuthInt => 2,
        _ => 1,
    }
}

/// The strongest protection that both sides have, and the largest message that the server takes.
fn choose_qop(offer: &[u8], flags: u32) -> HiveResult<(Qop, u32)> {
    let [offered, a, b, c] = *offer else {
        return Err(refused(
            "The server sent an invalid offer to protect messages",
        ));
    };
    let max_message = u32::from_be_bytes([0, a, b, c]);
    for (qop, needs) in [
        (Qop::AuthConf, CONFIDENTIALITY | INTEGRITY),
        (Qop::AuthInt, INTEGRITY),
        (Qop::Auth, 0),
    ] {
        if offered & qop_bit(qop) == 0 || flags & needs != needs {
            continue;
        }
        if qop != Qop::Auth && max_message == 0 {
            return Err(refused("The server takes no protected messages"));
        }
        return Ok((qop, max_message));
    }
    Err(refused(
        "The server offers no way to protect messages that this node has",
    ))
}

impl SaslSession for Session {
    fn initial_response(&mut self) -> HiveResult<Vec<u8>> {
        self.step(None)
    }

    fn evaluate_challenge(&mut self, challenge: &[u8]) -> HiveResult<Vec<u8>> {
        if !self.is_established {
            return self.step(Some(challenge));
        }
        if self.layer.is_some() {
            return Err(refused("The server went on after the end of the sign-in"));
        }
        self.choose_layer(challenge)
    }

    fn is_complete(&self) -> bool {
        self.layer.is_some()
    }

    fn negotiated_qop(&self) -> HiveResult<Qop> {
        let layer = self.layer.as_ref();
        let layer = layer.ok_or_else(|| refused("The sign-in to the server isn't complete"))?;
        Ok(layer.qop)
    }

    fn max_outgoing_plaintext(&self) -> usize {
        self.layer.as_ref().map_or(usize::MAX, |l| l.max_plaintext)
    }

    fn max_outgoing_protected(&self) -> usize {
        self.layer.as_ref().map_or(usize::MAX, |l| l.max_protected)
    }

    fn wrap(&mut self, message: &[u8]) -> HiveResult<Vec<u8>> {
        let is_encrypted = self.protection()? == Qop::AuthConf;
        let wrapped = self.context.wrap(is_encrypted, message);
        wrapped.map_err(|e| e.into_hive(AuthErrorKind::MessageProtection))
    }

    fn unwrap(&mut self, message: &[u8]) -> HiveResult<Vec<u8>> {
        let needs_encryption = self.protection()? == Qop::AuthConf;
        let error = |e: GssError| e.into_hive(AuthErrorKind::MessageProtection);
        let (message, is_encrypted) = self.context.unwrap(message).map_err(error)?;
        if needs_encryption && !is_encrypted {
            return Err(AuthError::new(
                AuthErrorKind::MessageProtection,
                "The server sent a message without encryption",
            )
            .into());
        }
        Ok(message)
    }
}

type Status = u32;

const MUTUAL: u32 = 2;
const REPLAY: u32 = 4;
const SEQUENCE: u32 = 8;
const CONFIDENTIALITY: u32 = 16;
const INTEGRITY: u32 = 32;

const COMPLETE: Status = 0;
const CONTINUE_NEEDED: Status = 1;
/// The bits of a status that are errors.
const ERRORS: Status = 0xffff_0000;
const INDEFINITE: u32 = u32::MAX;
const INITIATE: c_int = 1;
const STATUS_OF_GSSAPI: c_int = 1;
const STATUS_OF_KERBEROS: c_int = 2;

#[repr(C)]
struct Buffer {
    length: usize,
    value: *mut c_void,
}

impl Buffer {
    fn empty() -> Self {
        Self {
            length: 0,
            value: null_mut(),
        }
    }

    /// For the library to read from, which it does in spite of the pointer's type.
    fn of(bytes: &[u8]) -> Self {
        Self {
            length: bytes.len(),
            value: bytes.as_ptr() as *mut c_void,
        }
    }
}

#[repr(C)]
struct StoreEntry {
    key: *const c_char,
    value: *const c_char,
}

#[repr(C)]
struct Store {
    count: u32,
    entries: *const StoreEntry,
}

/// Declares the functions of the library and loads them by name.
macro_rules! gssapi {
    ($($name:ident($($arg:ty),*);)*) => {
        #[allow(non_snake_case)]
        struct Gssapi {
            $($name: unsafe extern "C" fn($($arg),*) -> Status,)*
            /// Type of names like `user@REALM` and `service/host@REALM`.
            principal_name: *mut c_void,
            _library: Library,
        }

        impl Gssapi {
            fn load(file: &str) -> Result<Self, libloading::Error> {
                // SAFETY: The library is MIT Kerberos, which has no requirements for its loading.
                // The types are those of its header gssapi.h, and the functions stay loaded as
                // long as `_library`, which is never closed.
                unsafe {
                    let library = Library::new(file)?;
                    let name_type = b"GSS_KRB5_NT_PRINCIPAL_NAME\0";
                    Ok(Self {
                        $($name: *library.get(concat!(stringify!($name), "\0").as_bytes())?,)*
                        principal_name: **library.get::<*mut *mut c_void>(name_type)?,
                        _library: library,
                    })
                }
            }
        }
    };
}

type Handle = *mut c_void;

gssapi! {
    gss_import_name(*mut Status, *mut Buffer, *mut c_void, *mut Handle);
    gss_release_name(*mut Status, *mut Handle);
    gss_acquire_cred_from(*mut Status, Handle, u32, *mut c_void, c_int, *const Store, *mut Handle, *mut *mut c_void, *mut u32);
    gss_release_cred(*mut Status, *mut Handle);
    gss_init_sec_context(*mut Status, Handle, *mut Handle, Handle, *mut c_void, u32, u32, *mut c_void, *mut Buffer, *mut *mut c_void, *mut Buffer, *mut u32, *mut u32);
    gss_delete_sec_context(*mut Status, *mut Handle, *mut Buffer);
    gss_wrap(*mut Status, Handle, c_int, u32, *mut Buffer, *mut c_int, *mut Buffer);
    gss_unwrap(*mut Status, Handle, *mut Buffer, *mut Buffer, *mut c_int, *mut u32);
    gss_wrap_size_limit(*mut Status, Handle, c_int, u32, u32, *mut u32);
    gss_release_buffer(*mut Status, *mut Buffer);
    gss_display_status(*mut Status, Status, c_int, *mut c_void, *mut u32, *mut Buffer);
}

// SAFETY: The library can be called by any thread. `principal_name` is a constant of it.
unsafe impl Send for Gssapi {}
// SAFETY: As above.
unsafe impl Sync for Gssapi {}

#[derive(Debug)]
struct GssError {
    message: String,
}

type GssResult<T> = Result<T, GssError>;

impl GssError {
    fn into_hive(self, kind: AuthErrorKind) -> hive_metastore::Error {
        AuthError::new(kind, self.message).into()
    }
}

fn gssapi() -> GssResult<&'static Gssapi> {
    static LOADED: OnceLock<Gssapi> = OnceLock::new();
    if let Some(gssapi) = LOADED.get() {
        return Ok(gssapi);
    }
    let file = match std::env::consts::OS {
        "macos" => "libgssapi_krb5.dylib",
        "windows" => "gssapi64.dll",
        _ => "libgssapi_krb5.so.2",
    };
    match Gssapi::load(file) {
        Ok(gssapi) => Ok(LOADED.get_or_init(|| gssapi)),
        Err(e) => Err(GssError {
            message: format!(
                "Kerberos needs the library {}, which Debian and Ubuntu have in the package libgssapi-krb5-2: {}",
                file, e
            ),
        }),
    }
}

/// Makes an error of a status that has one.
fn check(gssapi: &'static Gssapi, status: Status, detail: Status) -> GssResult<()> {
    if status & ERRORS == 0 {
        return Ok(());
    }
    let mut messages = Vec::new();
    for (code, kind) in [(status, STATUS_OF_GSSAPI), (detail, STATUS_OF_KERBEROS)] {
        if code == 0 {
            continue;
        }
        let mut more = 0;
        let mut ignored = 0;
        let mut message = OwnedBuffer(gssapi, Buffer::empty());
        // SAFETY: All pointers are to local variables of the types that the function takes.
        let shown = unsafe {
            (gssapi.gss_display_status)(
                &mut ignored,
                code,
                kind,
                null_mut(),
                &mut more,
                &mut message.1,
            )
        };
        if shown == COMPLETE {
            messages.push(String::from_utf8_lossy(message.bytes()).into_owned());
        }
    }
    if messages.is_empty() {
        messages.push(format!("GSSAPI status {:#x}, {:#x}", status, detail));
    }
    Err(GssError {
        message: messages.join(": "),
    })
}

/// A buffer that the library has filled.
struct OwnedBuffer(&'static Gssapi, Buffer);

impl OwnedBuffer {
    fn bytes(&self) -> &[u8] {
        if self.1.value.is_null() {
            return &[];
        }
        // SAFETY: The library has allocated `length` bytes at `value`, which are released with
        // `self` only.
        unsafe { std::slice::from_raw_parts(self.1.value.cast(), self.1.length) }
    }
}

impl Drop for OwnedBuffer {
    fn drop(&mut self) {
        // SAFETY: The buffer is empty or from the library, and nothing uses it after this.
        unsafe { (self.0.gss_release_buffer)(&mut 0, &mut self.1) };
    }
}

struct Name(Handle);

// SAFETY: The library doesn't tie names to threads.
unsafe impl Send for Name {}

impl Name {
    fn principal(name: &str) -> GssResult<Self> {
        let gssapi = gssapi()?;
        let (mut detail, mut handle) = (0, null_mut());
        // SAFETY: The buffer has the bytes of `name`, which outlive the call. The other pointers
        // are to local variables.
        let status = unsafe {
            (gssapi.gss_import_name)(
                &mut detail,
                &mut Buffer::of(name.as_bytes()),
                gssapi.principal_name,
                &mut handle,
            )
        };
        let name = Self(handle);
        check(gssapi, status, detail)?;
        Ok(name)
    }
}

impl Drop for Name {
    fn drop(&mut self) {
        if let (Ok(gssapi), false) = (gssapi(), self.0.is_null()) {
            // SAFETY: The name is from the library, and nothing uses it after this.
            unsafe { (gssapi.gss_release_name)(&mut 0, &mut self.0) };
        }
    }
}

struct Credential(Handle);

// SAFETY: The library doesn't tie credentials to threads.
unsafe impl Send for Credential {}

impl Credential {
    fn acquire(identity: Option<&ExplicitIdentity>) -> GssResult<Self> {
        let gssapi = gssapi()?;
        let name = identity.map(|i| Name::principal(&i.principal));
        let name = name.transpose()?;
        let text = |text: &str| {
            CString::new(text).map_err(|_| GssError {
                message: "The path of the keytab has a zero byte".to_string(),
            })
        };
        let mut texts = Vec::new();
        if let Some(identity) = identity {
            let keytab = text(&identity.keytab.path().to_string_lossy())?;
            texts.push((c"client_keytab", keytab));
            texts.push((c"ccache", text(&identity.ticket_cache)?));
        }
        let entries: Vec<_> = texts
            .iter()
            .map(|(key, value)| StoreEntry {
                key: key.as_ptr(),
                value: value.as_ptr(),
            })
            .collect();
        let store = Store {
            count: entries.len() as u32,
            entries: entries.as_ptr(),
        };
        let store = identity.map_or(null(), |_| &store as *const Store);
        let (mut detail, mut handle) = (0, null_mut());
        // SAFETY: `store` is null, which stands for the settings of the node, or has as many
        // entries as it says. They point to `texts`, which outlives the call. So does `name`.
        let status = unsafe {
            (gssapi.gss_acquire_cred_from)(
                &mut detail,
                name.as_ref().map_or(null_mut(), |name| name.0),
                INDEFINITE,
                null_mut(),
                INITIATE,
                store,
                &mut handle,
                null_mut(),
                null_mut(),
            )
        };
        let credential = Self(handle);
        check(gssapi, status, detail)?;
        Ok(credential)
    }
}

impl Drop for Credential {
    fn drop(&mut self) {
        if let (Ok(gssapi), false) = (gssapi(), self.0.is_null()) {
            // SAFETY: The credential is from the library, and nothing uses it after this.
            unsafe { (gssapi.gss_release_cred)(&mut 0, &mut self.0) };
        }
    }
}

struct Context(Handle);

// SAFETY: The library doesn't tie contexts to threads, only one of which can use a context at a
// time. All methods that use it take `&mut self`.
unsafe impl Send for Context {}

impl Context {
    /// Returns what to send to the server, whether the server is known now, and the flags of the
    /// connection.
    fn step(
        &mut self,
        credential: &Credential,
        target: &Name,
        token: Option<&[u8]>,
    ) -> GssResult<(Vec<u8>, bool, u32)> {
        let gssapi = gssapi()?;
        let mut token = Buffer::of(token.unwrap_or_default());
        let mut answer = OwnedBuffer(gssapi, Buffer::empty());
        let (mut detail, mut flags) = (0, 0);
        // SAFETY: `self.0` is null or a context of the library. The credential, the name and the
        // bytes of the token outlive the call. The other pointers are to local variables.
        let status = unsafe {
            (gssapi.gss_init_sec_context)(
                &mut detail,
                credential.0,
                &mut self.0,
                target.0,
                null_mut(),
                MUTUAL | REPLAY | SEQUENCE | CONFIDENTIALITY | INTEGRITY,
                INDEFINITE,
                null_mut(),
                &mut token,
                null_mut(),
                &mut answer.1,
                &mut flags,
                null_mut(),
            )
        };
        check(gssapi, status, detail)?;
        let is_established = status & CONTINUE_NEEDED == 0;
        Ok((answer.bytes().to_vec(), is_established, flags))
    }

    fn wrap(&mut self, encrypt: bool, message: &[u8]) -> GssResult<Vec<u8>> {
        let gssapi = gssapi()?;
        let mut wrapped = OwnedBuffer(gssapi, Buffer::empty());
        let (mut detail, mut is_encrypted) = (0, 0);
        // SAFETY: `self.0` is an established context, or the library refuses it. The bytes of the
        // message outlive the call. The other pointers are to local variables.
        let status = unsafe {
            (gssapi.gss_wrap)(
                &mut detail,
                self.0,
                encrypt.into(),
                0,
                &mut Buffer::of(message),
                &mut is_encrypted,
                &mut wrapped.1,
            )
        };
        check(gssapi, status, detail)?;
        if encrypt && is_encrypted == 0 {
            return Err(GssError {
                message: "The message couldn't be encrypted".to_string(),
            });
        }
        Ok(wrapped.bytes().to_vec())
    }

    /// Returns the message and whether it was encrypted.
    fn unwrap(&mut self, wrapped: &[u8]) -> GssResult<(Vec<u8>, bool)> {
        let gssapi = gssapi()?;
        let mut message = OwnedBuffer(gssapi, Buffer::empty());
        let (mut detail, mut is_encrypted) = (0, 0);
        // SAFETY: As in `wrap`.
        let status = unsafe {
            (gssapi.gss_unwrap)(
                &mut detail,
                self.0,
                &mut Buffer::of(wrapped),
                &mut message.1,
                &mut is_encrypted,
                null_mut(),
            )
        };
        check(gssapi, status, detail)?;
        // Other bits say that the message was repeated or isn't the next one.
        if status != COMPLETE {
            return Err(GssError {
                message: "Messages of the server came out of order".to_string(),
            });
        }
        Ok((message.bytes().to_vec(), is_encrypted != 0))
    }

    /// The largest message that has at most `max_protected` bytes when it's wrapped.
    fn max_plaintext(&mut self, encrypt: bool, max_protected: u32) -> GssResult<u32> {
        let gssapi = gssapi()?;
        let (mut detail, mut max) = (0, 0);
        // SAFETY: As in `wrap`.
        let status = unsafe {
            (gssapi.gss_wrap_size_limit)(
                &mut detail,
                self.0,
                encrypt.into(),
                0,
                max_protected,
                &mut max,
            )
        };
        check(gssapi, status, detail)?;
        Ok(max)
    }
}

impl Drop for Context {
    fn drop(&mut self) {
        if let (Ok(gssapi), false) = (gssapi(), self.0.is_null()) {
            // SAFETY: The context is from the library, and nothing uses it after this. No token for
            // the server is asked for.
            unsafe { (gssapi.gss_delete_sec_context)(&mut 0, &mut self.0, null_mut()) };
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const KEYTAB: &str = "BQIAAAA=";

    #[test]
    fn identities() {
        let identity = |principal, keytab| Identity::new(principal, keytab);
        let alice = identity(Some("alice@EXAMPLE.COM"), Some(KEYTAB)).unwrap();
        let path = alice.keytab().unwrap();
        assert_eq!(
            std::fs::read(&path).unwrap(),
            base64::decode(KEYTAB).unwrap()
        );
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(&path).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600);
        }
        let again = identity(Some("alice@EXAMPLE.COM"), Some("BQIA\n AAA=\n")).unwrap();
        let bob = identity(Some("bob@EXAMPLE.COM"), Some(KEYTAB)).unwrap();
        assert_eq!(alice.ticket_cache(), again.ticket_cache());
        assert_ne!(alice.ticket_cache(), bob.ticket_cache());
        assert!(Arc::ptr_eq(&alice.acquiring, &again.acquiring));
        assert!(!Arc::ptr_eq(&alice.acquiring, &bob.acquiring));
        drop(alice);
        assert!(!std::path::Path::new(&path).exists());

        assert_eq!(identity(None, None).unwrap().keytab(), None);
        for (principal, keytab) in [
            (Some("a@B"), None),
            (None, Some(KEYTAB)),
            (Some("a@B"), Some("/etc/passwd")),
            (Some("a@B"), Some("cm9vdDp4")),
        ] {
            identity(principal, keytab).unwrap_err();
        }
    }

    #[test]
    fn principal_of_the_service() {
        let service = |service| service_on_host(service, "HMS-1.example.com.");
        assert_eq!(service("hive/_HOST@R"), "hive/hms-1.example.com@R");
        assert_eq!(service("hive/other@R"), "hive/other@R");
    }

    #[test]
    fn strongest_protection_is_chosen() {
        let all = CONFIDENTIALITY | INTEGRITY;
        let choose = |offer: &[u8], flags| choose_qop(offer, flags).ok();
        assert_eq!(choose(&[7, 1, 0, 0], all), Some((Qop::AuthConf, 65536)));
        assert_eq!(choose(&[3, 1, 0, 0], all), Some((Qop::AuthInt, 65536)));
        assert_eq!(
            choose(&[7, 1, 0, 0], INTEGRITY),
            Some((Qop::AuthInt, 65536))
        );
        assert_eq!(choose(&[1, 0, 0, 0], all), Some((Qop::Auth, 0)));
        assert_eq!(choose(&[4, 1, 0, 0], INTEGRITY), None);
        assert_eq!(choose(&[7, 0, 0, 0], all), None);
        assert_eq!(choose(&[8, 1, 0, 0], all), None);
        assert_eq!(choose(&[7, 1, 0], all), None);
    }
}
