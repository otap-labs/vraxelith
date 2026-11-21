#![no_main]

libfuzzer_sys::fuzz_target!(|data: &[u8]| vraxelith_fuzz::otlp_metrics(data));
