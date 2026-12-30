//! A change of an entry's attributes against what other clients do to the entry
//! between its lookup and its update.

mod fake_filer;
use fake_filer::{append, chunks, file, FakeFiler};
use sw_client::filer_pb::Entry;
use sw_client::{EntryChange, FilerClient};

fn chmod(entry: &mut Entry) -> Result<(), ()> {
    entry.attributes.as_mut().unwrap().file_mode = 0o600;
    Ok(())
}

async fn change(client: &mut FilerClient) -> EntryChange<()> {
    client.change_entry("/d", "f", 7, chmod).await.unwrap()
}

#[tokio::test]
async fn a_change_keeps_what_another_client_wrote_meanwhile() {
    let mut writes = 0;
    let (filer, mut client) = FakeFiler::serve(file("f", 9, &["1,a"]), move |stored| {
        writes += 1;
        if writes <= 3 {
            append(stored.as_mut().unwrap(), "2,b");
        }
    })
    .await;
    let EntryChange::Stored(entry, _) = change(&mut client).await else {
        panic!("not stored");
    };
    assert_eq!(filer.entry().as_ref(), Some(&entry));
    assert_eq!(
        chunks(&entry),
        [("1,a", 10), ("2,b", 10), ("2,b", 10), ("2,b", 10)]
    );
    assert_eq!(entry.attributes.unwrap().file_mode, 0o600);
    assert_eq!(filer.updates(), 4);
}

#[tokio::test]
async fn a_change_gives_up_while_the_entry_keeps_changing() {
    let (filer, mut client) = FakeFiler::serve(file("f", 9, &[]), |stored| {
        append(stored.as_mut().unwrap(), "2,b");
    })
    .await;
    assert!(matches!(change(&mut client).await, EntryChange::Contended));
    let entry = filer.entry().unwrap();
    assert_eq!(entry.chunks.len(), filer.updates());
    assert_eq!(entry.attributes.unwrap().file_mode, 0o644);
}

#[tokio::test]
async fn a_change_does_not_bring_back_a_deleted_entry() {
    let (filer, mut client) =
        FakeFiler::serve(file("f", 9, &["1,a"]), |stored| *stored = None).await;
    assert!(matches!(change(&mut client).await, EntryChange::Missing));
    assert_eq!(filer.entry(), None);
}

#[tokio::test]
async fn a_change_waits_for_a_filer_that_answers_with_an_older_entry() {
    let old = file("f", 9, &["1,a"]);
    let new = file("f", 9, &["1,a", "2,b"]);
    let (filer, mut client) = FakeFiler::serve(new, |_| {}).await;
    filer.answer_lookups_with(vec![old; 9]);
    let EntryChange::Stored(entry, _) = change(&mut client).await else {
        panic!("not stored");
    };
    assert_eq!(chunks(&entry), [("1,a", 10), ("2,b", 10)]);
}
