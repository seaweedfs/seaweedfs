//! What a save adds to an entry that other clients changed since the session
//! began.

mod fake_filer;
use fake_filer::{append, chunks, file, FakeFiler};
use sw_client::filer_pb::{Entry, FileChunk};
use sw_client::{EntryChange, InlineChanged, SentSave, UnsavedWrites};

fn chunk(fid: &str, offset: i64, size: u64, ts: i64) -> FileChunk {
    FileChunk {
        file_id: fid.to_string(),
        offset,
        size,
        modified_ts_ns: ts,
        ..Default::default()
    }
}

/// The same writes, after saves that got no answer.
fn again<'a>(uploaded: &'a [FileChunk], size: u64, sent: &'a [SentSave]) -> UnsavedWrites<'a> {
    UnsavedWrites {
        sent,
        ..writes(uploaded, size)
    }
}

/// Saves of so many uploads and of the size.
fn sent(saves: &[(usize, u64)]) -> Vec<SentSave> {
    let mut sent = Vec::new();
    for &(uploads, size) in saves {
        SentSave::note(&mut sent, uploads, size);
    }
    sent
}

/// Writes of a session that began with a file of 10 bytes.
fn writes(uploaded: &[FileChunk], size: u64) -> UnsavedWrites<'_> {
    UnsavedWrites {
        uploaded,
        inline: &[],
        saved_size: 10,
        size,
        sent: &[],
        mtime: Some((5, 6)),
    }
}

fn size(entry: &Entry) -> u64 {
    entry.attributes.as_ref().unwrap().file_size
}

#[tokio::test]
async fn a_save_keeps_an_append_and_a_chmod_that_came_in_between() {
    let mut raced = false;
    let (filer, mut client) = FakeFiler::serve(file("f", 9, &["1,a"]), move |stored| {
        if !std::mem::replace(&mut raced, true) {
            let stored = stored.as_mut().unwrap();
            append(stored, "2,b");
            stored.attributes.as_mut().unwrap().file_mode = 0o700;
        }
    })
    .await;
    let uploaded = [chunk("3,c", 0, 1, 7)];
    let save = writes(&uploaded, 10);
    let saved = client.change_entry("/d", "f", 1, |entry| save.apply(entry));
    let EntryChange::Stored(entry, _) = saved.await.unwrap() else {
        panic!("not stored");
    };
    assert_eq!(filer.updates(), 2);
    assert_eq!(filer.entry().as_ref(), Some(&entry));
    assert_eq!(chunks(&entry), [("1,a", 10), ("3,c", 1), ("2,b", 10)]);
    let attributes = entry.attributes.unwrap();
    assert_eq!((attributes.file_size, attributes.file_mode), (20, 0o700));
    assert_eq!((attributes.mtime, attributes.mtime_ns), (5, 6));
}

#[test]
fn a_save_sets_the_size_only_as_far_as_the_session_grew_the_file() {
    let grown = [chunk("3,c", 10, 5, 7)];
    let mut entry = file("f", 9, &["1,a"]);
    writes(&grown, 15).apply(&mut entry).unwrap();
    assert_eq!(size(&entry), 15);

    // fallocate: longer, without a chunk
    let mut entry = file("f", 9, &["1,a"]);
    writes(&[], 40).apply(&mut entry).unwrap();
    assert_eq!(size(&entry), 40);

    // another client cut the file: only what was written after the cut is there
    let mut entry = file("f", 9, &[]);
    let one = [chunk("3,c", 4, 1, 7)];
    writes(&one, 10).apply(&mut entry).unwrap();
    assert_eq!((size(&entry), chunks(&entry)), (5, vec![("3,c", 1)]));
}

#[test]
fn a_save_sent_again_names_each_chunk_once() {
    let uploaded = [chunk("3,c", 0, 1, 7)];
    let mut entry = file("f", 9, &["1,a"]);
    writes(&uploaded, 10).apply(&mut entry).unwrap();
    let once = entry.clone();
    writes(&uploaded, 10).apply(&mut entry).unwrap();
    assert_eq!(entry, once);
}

#[test]
fn a_save_sent_again_grows_the_file_as_far_as_it_grew_since_the_first() {
    let uploaded = [chunk("3,c", 10, 5, 7)];
    let mut entry = file("f", 9, &["1,a"]);
    writes(&uploaded, 15).apply(&mut entry).unwrap();
    // Its answer is lost, and the session makes the file longer.
    again(&uploaded, 40, &sent(&[(1, 15)]))
        .apply(&mut entry)
        .unwrap();
    assert_eq!(size(&entry), 40);
}

#[test]
fn a_save_sent_again_does_not_undo_a_cut_that_came_after_the_first() {
    let mut uploaded = vec![chunk("3,c", 0, 15, 7)];
    let mut entry = file("f", 9, &["1,a"]);
    writes(&uploaded, 15).apply(&mut entry).unwrap();
    assert_eq!(size(&entry), 15);
    // Its answer is lost, and another client cuts the file.
    entry.chunks[0].size = 5;
    entry.attributes.as_mut().unwrap().file_size = 5;
    let cut = entry.clone();
    again(&uploaded, 15, &sent(&[(1, 15)]))
        .apply(&mut entry)
        .unwrap();
    assert_eq!(entry, cut);

    uploaded.push(chunk("3,d", 7, 1, 8));
    again(&uploaded, 15, &sent(&[(1, 15)]))
        .apply(&mut entry)
        .unwrap();
    assert_eq!(
        (size(&entry), chunks(&entry)),
        (8, vec![("3,c", 5), ("3,d", 1)])
    );
}

/// The filer has deleted what the cut removed.
#[test]
fn a_save_sent_again_does_not_bring_back_what_was_removed_since() {
    let uploaded = [chunk("3,c", 0, 10, 7), chunk("3,d", 10, 10, 8)];
    let mut cut = file("f", 9, &["1,a"]);
    writes(&uploaded, 20).apply(&mut cut).unwrap();
    cut.chunks.retain(|c| c.file_id == "3,c");
    cut.attributes.as_mut().unwrap().file_size = 10;
    let mut entry = cut.clone();
    again(&uploaded, 20, &sent(&[(2, 20)]))
        .apply(&mut entry)
        .unwrap();
    assert_eq!(entry, cut);

    // The first of two saves was stored, and only it: "3,d" is new.
    let two = sent(&[(1, 10), (2, 20)]);
    again(&uploaded, 20, &two).apply(&mut entry).unwrap();
    assert_eq!(chunks(&entry), [("3,c", 10), ("3,d", 10)]);
    assert_eq!(size(&entry), 20);
}

#[test]
fn a_save_names_the_uploads_that_newer_ones_cover() {
    let uploaded = [chunk("3,c", 0, 10, 7), chunk("3,d", 0, 10, 8)];
    let mut entry = file("f", 9, &["1,a"]);
    writes(&uploaded, 10).apply(&mut entry).unwrap();
    // The filer deletes "3,c" for it, and "1,a" because the entry loses it.
    assert_eq!(chunks(&entry), [("3,d", 10), ("3,c", 10)]);
}

#[test]
fn a_save_is_refused_when_the_inline_content_is_not_the_sessions() {
    let uploaded = [chunk("3,c", 0, 3, 7)];
    let mut entry = file("f", 9, &[]);
    entry.content = b"new".to_vec();
    let before = entry.clone();
    assert_eq!(writes(&uploaded, 10).apply(&mut entry), Err(InlineChanged));
    assert_eq!(entry, before);

    let seen = UnsavedWrites {
        inline: b"new",
        ..writes(&uploaded, 10)
    };
    seen.apply(&mut entry).unwrap();
    assert!(entry.content.is_empty());
    seen.apply(&mut entry).unwrap();
    assert_eq!(chunks(&entry), [("3,c", 3)]);

    // Another client stored the content as chunks, and changed it.
    let mut entry = file("f", 9, &["2,b"]);
    let before = entry.clone();
    assert_eq!(seen.apply(&mut entry), Err(InlineChanged));
    assert_eq!(entry, before);
}
