//! `SweepSpec::new` refuses a zero in any of its four numbers, naming the
//! field (plan BC, criterion 14).

use std::time::Duration;

use yadgar_sweep::SweepSpec;

fn refusal(days: u32, size: u32, cap: u32, interval: Duration) -> String {
    match SweepSpec::new("taskdb", "claim", days, size, cap, interval) {
        Ok(_) => panic!("a zero was accepted"),
        Err(e) => e.to_string(),
    }
}

#[test]
fn a_zero_is_refused_and_the_field_is_named() {
    let one = Duration::from_secs(1);
    assert!(refusal(0, 1, 1, one).contains("retention_days"));
    assert!(refusal(1, 0, 1, one).contains("batch_size"));
    assert!(refusal(1, 1, 0, one).contains("batch_cap"));
    assert!(refusal(1, 1, 1, Duration::ZERO).contains("interval"));
    assert!(SweepSpec::new("taskdb", "claim", 1, 1, 1, one).is_ok());
}

#[test]
fn a_module_or_kind_that_cannot_name_a_metric_is_refused() {
    let one = Duration::from_secs(1);
    for (module, kind, field) in [
        ("", "claim", "module"),
        ("task-db", "claim", "module"),
        ("taskdb", "", "kind"),
        ("taskdb", "Claim", "kind"),
    ] {
        let Err(e) = SweepSpec::new(module, kind, 1, 1, 1, one) else {
            panic!("{module:?}/{kind:?} was accepted");
        };
        assert!(e.to_string().contains(field), "{e}");
    }
}
