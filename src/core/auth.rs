use base64::{engine::general_purpose::STANDARD as BASE64, Engine as _};
use libloading::{Library, Symbol};
use reqwest::header::HeaderValue;
use std::{ffi::c_void, ptr};

#[repr(C)]
struct GssBufferDesc {
    length: usize,
    value: *mut c_void,
}

#[repr(C)]
struct GssOidDesc {
    length: u32,
    elements: *mut c_void,
}

static HOSTBASED_SERVICE_OID_BYTES: [u8; 10] =
    [0x2a, 0x86, 0x48, 0x86, 0xf7, 0x12, 0x01, 0x02, 0x01, 0x04];

type GssImportNameFn = unsafe extern "C" fn(
    minor_status: *mut u32,
    input_name_buffer: *const GssBufferDesc,
    input_name_type: *const GssOidDesc,
    output_name: *mut *mut c_void,
) -> u32;

type GssInitSecContextFn = unsafe extern "C" fn(
    minor_status: *mut u32,
    initiator_cred_handle: *mut c_void,
    context_handle: *mut *mut c_void,
    target_name: *mut c_void,
    mech_type: *const GssOidDesc,
    req_flags: u32,
    time_req: u32,
    input_chan_bindings: *const c_void,
    input_token: *const GssBufferDesc,
    actual_mech_type: *mut *mut GssOidDesc,
    output_token: *mut GssBufferDesc,
    ret_flags: *mut u32,
    time_rec: *mut u32,
) -> u32;

type GssReleaseBufferFn = unsafe extern "C" fn(*mut u32, *mut GssBufferDesc) -> u32;
type GssReleaseNameFn = unsafe extern "C" fn(*mut u32, *mut *mut c_void) -> u32;
type GssDeleteSecContextFn =
    unsafe extern "C" fn(*mut u32, *mut *mut c_void, *mut GssBufferDesc) -> u32;

fn get_spnego_header_impl(host: &str) -> Result<HeaderValue, String> {
    unsafe {
        let lib = Library::new("libgssapi_krb5.so.2")
            .or_else(|_| Library::new("libgssapi_krb5.so"))
            .map_err(|e| {
                format!(
                    "Could not load system Kerberos library (libgssapi_krb5.so.2): {}",
                    e
                )
            })?;

        let gss_import_name: Symbol<GssImportNameFn> =
            lib.get(b"gss_import_name").map_err(|e| e.to_string())?;
        let gss_init_sec_context: Symbol<GssInitSecContextFn> = lib
            .get(b"gss_init_sec_context")
            .map_err(|e| e.to_string())?;
        let gss_release_buffer: Symbol<GssReleaseBufferFn> =
            lib.get(b"gss_release_buffer").map_err(|e| e.to_string())?;
        let gss_release_name: Symbol<GssReleaseNameFn> =
            lib.get(b"gss_release_name").map_err(|e| e.to_string())?;
        let gss_delete_sec_context: Symbol<GssDeleteSecContextFn> = lib
            .get(b"gss_delete_sec_context")
            .map_err(|e| e.to_string())?;

        let mut service_bytes = format!("HTTP@{}", host).into_bytes();
        let input_buf = GssBufferDesc {
            length: service_bytes.len(),
            value: service_bytes.as_mut_ptr() as *mut c_void,
        };
        let oid = GssOidDesc {
            length: HOSTBASED_SERVICE_OID_BYTES.len() as u32,
            elements: HOSTBASED_SERVICE_OID_BYTES.as_ptr() as *mut c_void,
        };

        let mut minor: u32 = 0;
        let mut target_name: *mut c_void = ptr::null_mut();

        let major = gss_import_name(&mut minor, &input_buf, &oid, &mut target_name);
        if major != 0 {
            return Err(format!(
                "gss_import_name failed (major={}, minor={})",
                major, minor
            ));
        }

        let mut ctx: *mut c_void = ptr::null_mut();
        let mut out_token = GssBufferDesc {
            length: 0,
            value: ptr::null_mut(),
        };

        let major = gss_init_sec_context(
            &mut minor,
            ptr::null_mut(),
            &mut ctx,
            target_name,
            ptr::null(),
            0,
            0,
            ptr::null(),
            ptr::null(),
            ptr::null_mut(),
            &mut out_token,
            ptr::null_mut(),
            ptr::null_mut(),
        );

        // Release routines may overwrite minor, so capture failures first.
        let encoded = if major != 0 && major != 1 {
            Err(format!(
                "gss_init_sec_context failed (major={}, minor={}). Did you run kinit?",
                major, minor
            ))
        } else if out_token.value.is_null() || out_token.length == 0 {
            Err("GSS-API returned an empty initial token".to_owned())
        } else {
            let bytes = std::slice::from_raw_parts(out_token.value.cast::<u8>(), out_token.length);
            Ok(BASE64.encode(bytes))
        };

        if !out_token.value.is_null() {
            gss_release_buffer(&mut minor, &mut out_token);
        }
        if !ctx.is_null() {
            gss_delete_sec_context(&mut minor, &mut ctx, ptr::null_mut());
        }
        gss_release_name(&mut minor, &mut target_name);

        HeaderValue::from_str(&format!("Negotiate {}", encoded?)).map_err(|e| e.to_string())
    }
}

pub(crate) fn get_spnego_header(host: &str) -> super::error::Result<HeaderValue> {
    get_spnego_header_impl(host)
        .map_err(|e| super::error::Error::new(super::error::Kind::Authentication, e))
}

pub(crate) async fn spnego_header(host: &str) -> super::error::Result<HeaderValue> {
    let host = host.to_owned();
    tokio::task::spawn_blocking(move || get_spnego_header(&host))
        .await
        .map_err(|e| super::error::Error::new(super::error::Kind::Authentication, e.to_string()))?
}
