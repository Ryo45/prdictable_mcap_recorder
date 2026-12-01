use super::transform::{self, Transform};
use anyhow::{Result, ensure};

pub enum Metadata {
    Udp {
        source: std::net::SocketAddr,
        dest: Option<std::net::IpAddr>,
        interface: u32,
        port: u16,
    },
    Can {
        id: u32,
        interface: u32,
        fd: bool,
        flags: u8,
        dlc: u8,
    },
    Ros,
    Image {
        index: usize,
    },
}

pub struct Record<'a> {
    pub metadata: Metadata,
    pub payload: &'a [u8],
}

pub const HEADER: usize = 56;
pub const UDP_ENCODING: &str = "recorder-udp-v1";
pub const CAN_ENCODING: &str = "recorder-socketcan-v1";
pub const IMAGE_ENCODING: &str = "recorder-image-v1";

pub const BINARY_SCHEMA_ENCODING: &str = "recorder-binary-layout-json-v1";
pub const UDP_SCHEMA: &[u8] = include_bytes!("schemas/recorder-udp-v1.json");
pub const CAN_SCHEMA: &[u8] = include_bytes!("schemas/recorder-socketcan-v1.json");
pub const IMAGE_SCHEMA: &[u8] = include_bytes!("schemas/recorder-image-v1.json");

pub fn image_header(header: &mut [u8], size: usize, index: usize, transform: Transform) {
    header.fill(0);
    header[0] = 1;
    header[1] = u8::from(transform == Transform::Zstd);
    header[4..8].copy_from_slice(&(size as u32).to_le_bytes());
    header[8..12].copy_from_slice(&(index as u32).to_le_bytes());
}

pub fn capacity(max: usize, transform: Transform, ros: bool) -> usize {
    if ros {
        max
    } else {
        HEADER + transform::output_bound(transform, max)
    }
}

fn address(out: &mut [u8], address: std::net::IpAddr) -> u8 {
    match address {
        std::net::IpAddr::V4(ip) => {
            out[..4].copy_from_slice(&ip.octets());
            4
        }
        std::net::IpAddr::V6(ip) => {
            out.copy_from_slice(&ip.octets());
            6
        }
    }
}

/// Write the envelope and return the storage reserved for transformed bytes.
pub fn write_envelope<'a>(
    record: &Record<'_>,
    transform: Transform,
    out: &'a mut [u8],
) -> Result<&'a mut [u8]> {
    if matches!(record.metadata, Metadata::Ros) {
        ensure!(
            transform == Transform::Identity,
            "ROS CDR requires identity"
        );
        ensure!(record.payload.len() >= 4, "short ROS CDR");
        return Ok(out);
    }
    let (header, body) = out
        .split_at_mut_checked(HEADER)
        .ok_or_else(|| anyhow::anyhow!("short codec buffer"))?;
    header.fill(0);
    header[0] = 1;
    header[1] = u8::from(transform == Transform::Zstd);
    header[4..8].copy_from_slice(&(record.payload.len() as u32).to_le_bytes());
    match record.metadata {
        Metadata::Udp {
            source,
            dest,
            interface,
            port,
        } => {
            header[2] = address(&mut header[24..40], source.ip());
            header[3] = dest.map_or(0, |ip| address(&mut header[40..56], ip));
            header[8..12].copy_from_slice(&interface.to_le_bytes());
            header[12..14].copy_from_slice(&source.port().to_le_bytes());
            header[14..16].copy_from_slice(&port.to_le_bytes());
            if let std::net::SocketAddr::V6(source) = source {
                header[16..20].copy_from_slice(&source.scope_id().to_le_bytes());
            }
        }
        Metadata::Can {
            id,
            interface,
            fd,
            flags,
            dlc,
        } => {
            header[2] = u8::from(fd);
            header[3] = flags;
            header[8..12].copy_from_slice(&interface.to_le_bytes());
            header[12..16].copy_from_slice(&id.to_le_bytes());
            header[16] = dlc;
        }
        Metadata::Ros => unreachable!(),
        Metadata::Image { index } => header[8..12].copy_from_slice(&(index as u32).to_le_bytes()),
    }
    Ok(body)
}

pub fn decode<'a>(
    encoding: &str,
    bytes: &'a [u8],
    max: usize,
) -> Result<std::borrow::Cow<'a, [u8]>> {
    if encoding == "cdr" {
        ensure!((4..=max).contains(&bytes.len()), "invalid CDR length");
        return Ok(bytes.into());
    }
    ensure!(
        bytes.len() >= HEADER && bytes[0] == 1,
        "invalid live codec header"
    );
    let length = u32::from_le_bytes(bytes[4..8].try_into()?) as usize;
    ensure!(length <= max, "decoded payload exceeds limit");
    match encoding {
        UDP_ENCODING => ensure!(
            matches!(bytes[2], 4 | 6) && matches!(bytes[3], 0 | 4 | 6),
            "invalid address family"
        ),
        CAN_ENCODING => ensure!(
            matches!(bytes[2], 0 | 1) && length <= if bytes[2] == 1 { 64 } else { 8 },
            "invalid CAN length or form"
        ),
        IMAGE_ENCODING => ensure!(
            length == max && bytes[2..4] == [0, 0] && bytes[12..HEADER].iter().all(|b| *b == 0),
            "invalid direct image length or reserved fields"
        ),
        _ => anyhow::bail!("unsupported live encoding"),
    }
    super::transform::restore(bytes[1], &bytes[HEADER..], length)
}

pub fn validate(encoding: &str, bytes: &[u8], max: usize) -> Result<()> {
    decode(encoding, bytes, max).map(drop)
}

pub fn validate_schema(encoding: &str, schema_encoding: &str, data: &[u8]) -> Result<()> {
    if encoding == "cdr" {
        ensure!(
            schema_encoding == "ros2msg" && !data.is_empty() && std::str::from_utf8(data).is_ok(),
            "invalid ROS 2 schema"
        );
        return Ok(());
    }
    let (legacy, embedded) = match encoding {
        UDP_ENCODING => (
            b"recorder-udp-v1; see real-source-architecture.md".as_slice(),
            UDP_SCHEMA,
        ),
        CAN_ENCODING => (
            b"recorder-socketcan-v1; see real-source-architecture.md".as_slice(),
            CAN_SCHEMA,
        ),
        IMAGE_ENCODING => (b"".as_slice(), IMAGE_SCHEMA),
        _ => anyhow::bail!("unknown live schema"),
    };
    match schema_encoding {
        "recorder-binary-v1" => ensure!(
            !legacy.is_empty() && data == legacy,
            "unknown legacy codec schema"
        ),
        BINARY_SCHEMA_ENCODING => {
            let expected: serde_json::Value = serde_json::from_slice(embedded)?;
            let actual: serde_json::Value = serde_json::from_slice(data)?;
            ensure!(actual == expected, "embedded codec schema mismatch");
        }
        _ => anyhow::bail!("unsupported codec schema encoding"),
    }
    Ok(())
}

#[cfg(test)]
#[test]
fn bounded_transform_roundtrips_zero_length_and_binary_datagrams() {
    for bytes in [&[][..], &[9, 0, 3, 0, 255][..]] {
        for mode in [Transform::Identity, Transform::Zstd] {
            let mut output = vec![0; capacity(bytes.len(), mode, false)];
            let record = Record {
                metadata: Metadata::Udp {
                    source: "127.0.0.1:1234".parse().unwrap(),
                    dest: Some("127.0.0.1".parse().unwrap()),
                    interface: 1,
                    port: 10000,
                },
                payload: bytes,
            };
            let mut pipeline = transform::Pipeline::new(mode).unwrap();
            let body = write_envelope(&record, mode, &mut output).unwrap();
            let size = HEADER + pipeline.apply(bytes, body).unwrap();
            assert_eq!(
                decode(UDP_ENCODING, &output[..size], bytes.len()).unwrap(),
                bytes
            );
            assert!(decode(UDP_ENCODING, &output[..size - 1], bytes.len()).is_err());
        }
    }
}
