//! `borg_stuck_job_waited_seconds`: one series per stuck job, so an alert
//! can name the repository, run, job, labels and the queen's reason. The
//! job's name is `job_name`: `job` is the scrape job.

use super::label_value;
use crate::queen::StuckJob;

/// The gauge's series: labels and seconds waited, one per stuck job.
pub(super) fn rows(jobs: &[StuckJob]) -> Vec<(String, f64)> {
    jobs.iter()
        .map(|j| {
            (
                format!(
                    "repo=\"{}\",run_id=\"{}\",job_id=\"{}\",job_name=\"{}\",labels=\"{}\",class=\"{}\",scope=\"{}\",reason=\"{}\"",
                    label_value(&j.repo),
                    j.run_id,
                    j.job_id,
                    label_value(&j.name),
                    label_value(&j.labels.join(",")),
                    j.class,
                    j.scope.as_str(),
                    j.reason.as_str(),
                ),
                j.waited_secs as f64,
            )
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classes::{Class, Scope};
    use crate::queen::StuckReason;

    #[test]
    fn a_stuck_job_series_names_it_without_clashing_with_the_scrape_job_label() {
        let job = StuckJob {
            repo: "dx-corp/k8s".to_owned(),
            run_id: 49_481_470_419,
            job_id: 152_366_653_329,
            name: "record \"promotion\" evidence".to_owned(),
            labels: vec!["example-runner-main-deploy".to_owned()],
            class: Class::Medium,
            scope: Scope::Deploy,
            queued_at: 0,
            waited_secs: 78_011,
            reason: StuckReason::NewerJobPickedFirst,
            reason_detail: String::new(),
        };
        let rows = rows(std::slice::from_ref(&job));
        let (labels, value) = &rows[0];
        assert!((value - 78_011.0).abs() < f64::EPSILON);
        assert!(
            labels.contains(r#"job_name="record \"promotion\" evidence""#),
            "{labels}"
        );
        assert!(
            labels.contains(r#"reason="newer_job_picked_first""#),
            "{labels}"
        );
        assert!(!labels.contains(",job=\""), "{labels}");
    }
}
