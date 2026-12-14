#![cfg(feature = "dial9")]
use dial9::{Dial9HandleTokioExt, DiskBuffer, TokioAttachOptions, format::Decoder};
use metrique::{emf::Emf, unit_of_work::metrics};
use metrique_writer::{FormatExt, in_memory::InMemoryMakeWriter};
use obs::setup::Builder;

#[metrics]
struct Fetch {
    count: u64,
}

#[test]
fn actual_runtime_records_the_originating_task_and_filters_emf() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("obs.bin");
    let recorder = dial9::recorder(DiskBuffer::single_file(&path).unwrap()).build();
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.worker_threads(2).enable_all();
    let rt = recorder
        .handle()
        .attach_tokio_runtime(builder, TokioAttachOptions::default())
        .unwrap();
    let output = InMemoryMakeWriter::new();
    let stream =
        Emf::all_validations("Test".into(), vec![vec![]]).output_to_makewriter(output.clone());
    let (guard, task) = rt.block_on(async {
        tokio::spawn(async move {
            let guard = Builder::new("dial")
                .prefix("pokemon")
                .metrics_sink(stream)
                .dial9_current()
                .dial9_recorder(recorder)
                .install()
                .unwrap();
            let task = obs::spawn(obs::with_context(async {
                let event = tracing::info_span!("fetch_request")
                    .in_scope(|| Fetch { count: 7 }.append_on_drop(obs::sink()));
                obs::set_propagated("request.id", "first");
                let id = tokio::task::id().to_string();
                obs::spawn(async move {
                    drop(event);
                })
                .await
                .unwrap();
                id
            }))
            .await
            .unwrap();
            (guard, task)
        })
        .await
        .unwrap()
    });
    drop(rt);
    drop(guard);
    let json: serde_json::Value = serde_json::from_slice(&output.drain().bytes).unwrap();
    assert_eq!(json["count"], 7);
    assert_eq!(json["pokemon.request.id"], "first");
    assert!(!json.to_string().contains("dial9."));
    let mut found = false;
    let mut span = false;
    for file in std::fs::read_dir(dir.path()).unwrap() {
        let bytes = std::fs::read(file.unwrap().path()).unwrap();
        let Some(mut decoder) = Decoder::new(&bytes) else {
            continue;
        };
        decoder
            .for_each_event(|ev| {
                if ev.name == "ObsSpan" {
                    span |= format!("{:?}", ev.fields).contains("fetch_request");
                }
                if ev.name != "metrique:Fetch" {
                    return;
                }
                found = true;
                let fields = ev.schema.fields();
                let value = |name: &str| {
                    let index = fields.iter().position(|f| f.name() == name).unwrap();
                    format!("{:?}", ev.fields[index])
                };
                assert_eq!(value("dial9.tokio.task_id"), format!("Varint({task})"));
                assert!(value("dial9.span.duration_ns").starts_with("Varint("));
                assert_eq!(value("count"), "Varint(7)");
            })
            .unwrap();
    }
    assert!(span, "missing tracing interval");
    assert!(found, "missing metrique:Fetch trace record");
}
