fn main() -> anyhow::Result<()> {
    let path = std::env::args().nth(1).expect("config path");
    let c = vraxelith_server::Config::load(std::path::Path::new(&path))?;
    let e = c.engine_config()?;
    println!(
        "storage.compaction_malloc_trim = {:?}; storage.compaction_malloc_trim_fallback = {:?}",
        c.storage.compaction_malloc_trim, c.storage.compaction_malloc_trim_fallback
    );
    println!(
        "engine: compaction.enabled = {}, malloc_trim = {}, malloc_trim_fallback = {:?}",
        e.compaction.enabled, e.compaction.malloc_trim, e.compaction.malloc_trim_fallback
    );
    Ok(())
}
