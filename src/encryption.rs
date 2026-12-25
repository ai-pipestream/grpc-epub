// SPDX-License-Identifier: Apache-2.0

//! `META-INF/encryption.xml`: which entries are only font-obfuscated, and
//! which make the book one this service cannot open.

use std::collections::{HashMap, HashSet};

use quick_xml::events::{BytesStart, Event};
use tonic::Status;

use crate::extract::lookup;
use crate::href::{self, Target};
use crate::opf::{XmlError, attribute, check_doctype, reader};

/// Archive path of the encryption descriptor, which lists every resource the
/// book stores encrypted or font-obfuscated. See [`obfuscated_entries`].
pub const ENCRYPTION_PATH: &str = "META-INF/encryption.xml";

/// The IDPF font-obfuscation algorithm (EPUB Open Container Format).
///
/// Not encryption: the key is the book's own unique identifier, and only the
/// first kilobyte of the font is scrambled. Its purpose is to stop a font
/// being lifted out of the archive by unzipping it, not to protect the book.
pub const IDPF_OBFUSCATION: &str = "http://www.idpf.org/2008/embedding";

/// Adobe's font-obfuscation algorithm, the IDPF one's predecessor, keyed by
/// the book's UUID identifier. Not encryption either.
pub const ADOBE_OBFUSCATION: &str = "http://ns.adobe.com/pdf/enc#RC";

/// One `<EncryptedData>` or `<EncryptedKey>` of `META-INF/encryption.xml`.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Encrypted {
    /// The `Algorithm` of its own `<EncryptionMethod>`, empty when it
    /// declared none.
    pub algorithm: String,
    /// The `URI` of its `<CipherReference>`, raw: relative to the container
    /// root and still percent-encoded. Empty when it names no resource, as an
    /// `<EncryptedKey>` does not.
    pub uri: String,
}

impl Encrypted {
    /// Whether this is font obfuscation rather than encryption.
    #[must_use]
    pub fn is_obfuscation(&self) -> bool {
        self.algorithm == IDPF_OBFUSCATION || self.algorithm == ADOBE_OBFUSCATION
    }
}

/// Parse `META-INF/encryption.xml` into everything it declares encrypted.
///
/// Every `<EncryptedData>` and every `<EncryptedKey>` is a record, nested or
/// not, so a key wrapped inside the data it unlocks is reported as well: a
/// caller deciding whether a book is DRM'd must see every algorithm in the
/// file, not only the ones attached to a resource. Elements are matched by
/// local name, so whichever prefix the producer bound the XML Encryption
/// namespace to reads the same.
///
/// # Errors
///
/// [`XmlError::Malformed`] if the XML does not parse,
/// [`XmlError::EntityDeclaration`] if it declares entities.
pub fn parse_encryption(bytes: &[u8]) -> Result<Vec<Encrypted>, XmlError> {
    /// Whether an element opens a record.
    fn is_record(local: &str) -> bool {
        local == "EncryptedData" || local == "EncryptedKey"
    }
    /// Apply a start tag to the innermost open record.
    fn describe(open: &mut [(usize, Encrypted)], start: &BytesStart<'_>) {
        let Some((_, record)) = open.last_mut() else {
            return;
        };
        match start.local_name().as_ref() {
            "EncryptionMethod" if record.algorithm.is_empty() => {
                record.algorithm = attribute(start, "Algorithm");
            }
            "CipherReference" if record.uri.is_empty() => {
                record.uri = attribute(start, "URI");
            }
            _ => {}
        }
    }

    let mut reader = reader(bytes);
    let mut buf = Vec::new();
    // Records still open, with the depth of the element that opened each.
    let mut open: Vec<(usize, Encrypted)> = Vec::new();
    let mut found = Vec::new();
    let mut depth = 0usize;

    loop {
        match reader.read_event_into(&mut buf)? {
            Event::DocType(dtd) => check_doctype(dtd.as_ref())?,
            Event::Start(start) => {
                depth += 1;
                if is_record(start.local_name().as_ref()) {
                    open.push((depth, Encrypted::default()));
                } else {
                    describe(&mut open, &start);
                }
            }
            Event::Empty(start) => {
                if is_record(start.local_name().as_ref()) {
                    // Says nothing about an algorithm, so it reads as one
                    // with none declared, which no caller treats as benign.
                    found.push(Encrypted::default());
                } else {
                    describe(&mut open, &start);
                }
            }
            Event::End(_) => {
                if open.last().is_some_and(|(at, _)| *at == depth) {
                    found.extend(open.pop().map(|(_, record)| record));
                }
                depth = depth.saturating_sub(1);
            }
            Event::Eof => break,
            _ => {}
        }
        buf.clear();
    }

    Ok(found)
}

/// Read `META-INF/encryption.xml` as policy: the archive entries the book
/// stores font-obfuscated, or a refusal.
///
/// Font obfuscation is not DRM. Retail books, and books built by InDesign or
/// Calibre, routinely scramble the first kilobyte of each embedded font with
/// the IDPF or Adobe algorithm, keyed by the book's own identifier, while
/// every chapter and image stays plain; refusing them refused readable
/// books. Any other algorithm, a record that names none, or a key wrapped for
/// some reader's private key is real encryption, and the book is refused as a
/// format this service does not implement.
///
/// Paths are relative to the container root. One that only resolves against
/// `META-INF/`, a known producer slip, is read that way too, and one that
/// names nothing in the archive obfuscates nothing.
///
/// # Errors
///
/// `UNIMPLEMENTED` for anything but font obfuscation, `INVALID_ARGUMENT` when
/// the descriptor is not readable XML.
pub fn obfuscated_entries(
    descriptor: &[u8],
    index: &HashMap<String, usize>,
) -> Result<HashSet<usize>, Status> {
    let records = parse_encryption(descriptor).map_err(|e| e.status(ENCRYPTION_PATH))?;
    if let Some(drm) = records.iter().find(|record| !record.is_obfuscation()) {
        let algorithm = if drm.algorithm.is_empty() {
            "an unnamed algorithm".to_owned()
        } else {
            format!("{:?}", drm.algorithm)
        };
        return Err(Status::unimplemented(format!(
            "{ENCRYPTION_PATH} declares encryption with {algorithm}, which is not font \
             obfuscation; DRM is not supported"
        )));
    }
    Ok(records
        .iter()
        .filter_map(|record| {
            ["", "META-INF"]
                .into_iter()
                .find_map(|base| match href::resolve(base, &record.uri) {
                    Ok(Target::Entry(path)) => lookup(index, &path, base, &record.uri),
                    _ => None,
                })
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Two fonts, one obfuscated each way, the shape InDesign and Calibre
    /// write.
    const OBFUSCATED_FONTS: &[u8] = br#"<?xml version="1.0" encoding="UTF-8"?>
<encryption xmlns="urn:oasis:names:tc:opendocument:xmlns:container"
            xmlns:enc="http://www.w3.org/2001/04/xmlenc#">
  <enc:EncryptedData>
    <enc:EncryptionMethod Algorithm="http://www.idpf.org/2008/embedding"/>
    <enc:CipherData><enc:CipherReference URI="OEBPS/fonts/serif.otf"/></enc:CipherData>
  </enc:EncryptedData>
  <enc:EncryptedData>
    <enc:EncryptionMethod Algorithm="http://ns.adobe.com/pdf/enc#RC"/>
    <enc:CipherData><enc:CipherReference URI="OEBPS/fonts/sans%20bold.otf"/></enc:CipherData>
  </enc:EncryptedData>
</encryption>"#;

    #[test]
    fn font_obfuscation_reads_as_obfuscation_not_encryption() {
        let found = parse_encryption(OBFUSCATED_FONTS).unwrap();
        assert_eq!(found.len(), 2);
        assert!(found.iter().all(Encrypted::is_obfuscation));
        assert_eq!(found[0].uri, "OEBPS/fonts/serif.otf");
        assert_eq!(
            found[1].uri, "OEBPS/fonts/sans%20bold.otf",
            "the reference is kept raw; resolving it is the caller's job"
        );
    }

    #[test]
    fn a_key_wrapped_inside_its_data_is_reported_as_well() {
        let wrapped = br#"<encryption xmlns="urn:oasis:names:tc:opendocument:xmlns:container"
  xmlns:enc="http://www.w3.org/2001/04/xmlenc#" xmlns:ds="http://www.w3.org/2000/09/xmldsig#">
  <enc:EncryptedData>
    <enc:EncryptionMethod Algorithm="http://www.idpf.org/2008/embedding"/>
    <ds:KeyInfo><enc:EncryptedKey>
      <enc:EncryptionMethod Algorithm="http://www.w3.org/2001/04/xmlenc#rsa-1_5"/>
    </enc:EncryptedKey></ds:KeyInfo>
    <enc:CipherData><enc:CipherReference URI="OEBPS/text/chap1.xhtml"/></enc:CipherData>
  </enc:EncryptedData>
</encryption>"#;
        let found = parse_encryption(wrapped).unwrap();
        assert_eq!(found.len(), 2, "the key and the data are two records");
        let key = found.iter().find(|record| record.uri.is_empty()).unwrap();
        assert_eq!(key.algorithm, "http://www.w3.org/2001/04/xmlenc#rsa-1_5");
        assert!(!key.is_obfuscation());
        let data = found.iter().find(|record| !record.uri.is_empty()).unwrap();
        assert_eq!(
            data.algorithm, IDPF_OBFUSCATION,
            "the key's method does not overwrite the data's own"
        );
    }

    #[test]
    fn encrypted_data_naming_no_algorithm_is_not_obfuscation() {
        let unnamed = br#"<encryption><EncryptedData><CipherData>
  <CipherReference URI="OEBPS/text/chap1.xhtml"/></CipherData></EncryptedData></encryption>"#;
        let found = parse_encryption(unnamed).unwrap();
        assert_eq!(found.len(), 1);
        assert!(!found[0].is_obfuscation());
        assert_eq!(found[0].uri, "OEBPS/text/chap1.xhtml");
    }

    #[test]
    fn an_encryption_descriptor_declaring_an_entity_is_refused() {
        let hostile = br#"<!DOCTYPE encryption [ <!ENTITY xxe SYSTEM "file:///etc/passwd"> ]>
<encryption><EncryptedData/></encryption>"#;
        assert_eq!(parse_encryption(hostile), Err(XmlError::EntityDeclaration));
    }
}
