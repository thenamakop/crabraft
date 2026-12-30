//! Creating a node, and its identity (Raft design 13.8).

use crabraft_core::{HardState, LogIndex, NodeId, Term, check_members};

use crate::files::{FileError, FileErrorKind, Files, LOCK, Listed};
use crate::format::{Content, Header, Place, VERSION, content, encode, frame};
use crate::log::{done, failed};
use crate::process::Operation;
use crate::recovery::{HEADER_LEN, Identity, NEW_LOG_LEN, segment_name};
use crate::refusal::{Cause, CreateError, StorageFailed};

/// The fingerprint of a cluster, shown as 8 hex digits (N1). The order of the members doesn't
/// matter.
#[must_use]
pub fn fingerprint(cluster: u64, members: &[NodeId]) -> u32 {
    let mut sorted = members.to_vec();
    sorted.sort_unstable();
    let mut bytes = cluster.to_le_bytes().to_vec();
    bytes.extend(VERSION.to_le_bytes());
    bytes.extend(sorted.iter().flat_map(|id| id.0.to_le_bytes()));
    crc32c::crc32c(&bytes)
}

/// Makes a node's folder with its first segment, and gives the fingerprint (rule K9). The
/// created record is written only after everything before it is durable, so reading it proves
/// that the earlier steps finished. Any failure stops the creation (rule K2).
///
/// The lock stays with `files`, so a start in the same process works with the same object.
///
/// # Errors
/// [`CreateError`].
pub fn create(files: &mut impl Files, identity: &Identity) -> Result<u32, CreateError> {
    check_members(identity.node, &identity.members).map_err(CreateError::Members)?;
    let segment = segment_name(1);
    let (header, created) = first_records(identity, &segment)?;

    // Before anything in the folder is made or deleted.
    let found = may_create(files)?;
    match files.make_folder() {
        // What it holds was looked at above.
        Err(error) if error.kind == FileErrorKind::AlreadyExists => {}
        result => done(result, Operation::MakeFolder, "")?,
    }
    if !found.iter().any(|name| name == LOCK) {
        match files.create(LOCK) {
            // Another creation made it since the look: the lock below decides.
            Err(error) if error.kind == FileErrorKind::AlreadyExists => {}
            result => done(result, Operation::Create, LOCK)?,
        }
    }
    files.lock().map_err(|error| match error.kind {
        FileErrorKind::LockHeld => CreateError::InUse,
        _ => failed(LOCK, Cause::Lock(error)).into(),
    })?;
    // Another creation may have finished between the first look and the lock.
    let found = may_create(files)?;
    // A new file gets a new name in the folder, which the folder sync below then covers.
    if found.contains(&segment) {
        done(files.delete(&segment), Operation::Delete, &segment)?;
    }
    done(files.create(&segment), Operation::Create, &segment)?;
    done(
        files.write(&segment, 0, &header),
        Operation::Write,
        &segment,
    )?;
    done(files.sync(&segment), Operation::Sync, &segment)?;
    // The names are there already, so creating again couldn't make up for a failure here.
    done(files.sync_folder(), Operation::SyncFolder, "").map_err(CreateError::NotDurable)?;
    done(files.sync_parent(), Operation::SyncParent, "").map_err(CreateError::NotDurable)?;
    done(
        files.write(&segment, HEADER_LEN, &created),
        Operation::Write,
        &segment,
    )?;
    done(files.sync(&segment), Operation::Sync, &segment)?;
    Ok(fingerprint(identity.cluster, &identity.members))
}

/// The header and the created record of a new node.
fn first_records(identity: &Identity, name: &str) -> Result<(Vec<u8>, Vec<u8>), StorageFailed> {
    let header = Content::Header(Header {
        cluster: identity.cluster,
        node: identity.node,
        members: identity.members.clone(),
        snapshot: None,
        last_index: LogIndex(0),
        last_term: Term(0),
    });
    let record = |position, sequence, content| {
        let place = Place {
            segment: 1,
            position,
            sequence,
        };
        let new = HardState {
            term: Term(0),
            vote: None,
        };
        encode(place, new, content).map_err(|_| failed(name, Cause::DoesNotFit))
    };
    Ok((
        record(0, 1, &header)?,
        record(HEADER_LEN, 2, &Content::Created)?,
    ))
}

/// Rule N3: creation may go on only if the folder holds nothing but `LOCK` and a segment 1
/// that is too short to hold a vote and has no created record. Gives the names that are there.
/// Nothing is changed.
fn may_create(files: &impl Files) -> Result<Vec<String>, CreateError> {
    let listed = match files.list() {
        Ok(listed) => listed,
        Err(error) if error.kind == FileErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(failed("", Cause::Read(error)).into()),
    };
    match why_used(files, &listed) {
        Ok(None) => Ok(listed.into_iter().map(|file| file.name).collect()),
        Ok(Some(found)) => Err(CreateError::Used { found }),
        Err(error) => Err(failed(&segment_name(1), Cause::Read(error)).into()),
    }
}

/// What in a folder with these files speaks against rule N3, `None` if nothing does. The
/// create command asks it, and so does the start for the message of F4, so that the two can't
/// differ. Segment 1 is read only if nothing else speaks against it.
pub(crate) fn why_used(files: &impl Files, listed: &[Listed]) -> Result<Option<String>, FileError> {
    let segment = segment_name(1);
    let mut others = listed.iter();
    if let Some(file) = others.find(|file| file.name != LOCK && file.name != segment) {
        return Ok(Some(file.name.clone()));
    }
    let Some(file) = listed.iter().find(|file| file.name == segment) else {
        return Ok(None);
    };
    if file.len > NEW_LOG_LEN {
        return Ok(Some(format!("{segment} with {} bytes", file.len)));
    }
    let bytes = files.read(&segment)?;
    // Neither the header nor the number is asked.
    let created = frame(&bytes, HEADER_LEN, 1, None)
        .is_ok_and(|found| matches!(content(&found), Ok((_, Content::Created))));
    Ok(created.then(|| format!("a created record in {segment}")))
}
