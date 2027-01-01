//! Offline experiment for issue #6. All headlines and outcomes are synthetic.
//! Run with cargo test --locked feed::evaluation -- --nocapture.
//! Candidates represent suggestions for investigation. Counts use fixture group
//! IDs as ground truth for matching reposts. Delivery and model costs are outside
//! this replay, and the fixture results cannot estimate real-world error rates.
use super::{parse, utc, words};
use crate::{Source, Status};
use std::collections::{BTreeMap, HashMap};
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Label {
    AdvanceNotice,
    Completion,
    RevisedTime,
    ClaimableCredit,
    Speculation,
    Unrelated,
    InsufficientEvidence,
}

impl Label {
    fn is_reset(self) -> bool {
        matches!(
            self,
            Self::AdvanceNotice | Self::Completion | Self::RevisedTime
        )
    }
}

#[derive(Clone, Copy)]
struct Item<'a> {
    group: &'a str,
    observed_hour: i64,
    effective_hour: Option<i64>,
    label: Label,
    title: &'a str,
}

fn fixture() -> Vec<Item<'static>> {
    // Hours relative to 2026-12-28 00:00 UTC, the fixed train/holdout boundary.
    include_str!("../../tests/fixtures/ambiguous-reset.tsv")
        .lines()
        .skip(1)
        .map(|line| {
            let [group, observed, effective, label, title]: [&str; 5] =
                line.split('\t').collect::<Vec<_>>().try_into().unwrap();
            let label = match label {
                "advance_notice" => Label::AdvanceNotice,
                "completion" => Label::Completion,
                "revised_time" => Label::RevisedTime,
                "claimable_credit" => Label::ClaimableCredit,
                "speculation" => Label::Speculation,
                "unrelated" => Label::Unrelated,
                "insufficient_evidence" => Label::InsufficientEvidence,
                _ => panic!("unknown label: {label}"),
            };
            let effective_hour = (effective != "-").then(|| effective.parse().unwrap());
            assert_eq!(
                effective_hour.is_some(),
                label.is_reset() || label == Label::ClaimableCredit,
                "{group}"
            );
            assert!(!group.is_empty() && !title.is_empty());
            Item {
                group,
                observed_hour: observed.parse().unwrap(),
                effective_hour,
                label,
                title,
            }
        })
        .collect()
}

type Groups<'a> = BTreeMap<&'a str, Vec<Item<'a>>>;

fn split<'a>(items: &[Item<'a>]) -> Result<(Groups<'a>, Groups<'a>), &'static str> {
    let (mut train, mut holdout) = (Groups::new(), Groups::new());
    for &item in items {
        let partition = if item.observed_hour < 0 {
            &mut train
        } else {
            &mut holdout
        };
        partition.entry(item.group).or_default().push(item);
    }
    if train.keys().any(|id| holdout.contains_key(id)) {
        return Err("event group crosses the time boundary");
    }
    for items in train.values_mut().chain(holdout.values_mut()) {
        items.sort_by_key(|item| item.observed_hour);
        let first = items[0];
        if items
            .iter()
            .any(|item| item.label != first.label || item.effective_hour != first.effective_hour)
        {
            return Err("event group has inconsistent ground truth");
        }
    }
    Ok((train, holdout))
}

#[derive(Default)]
struct NaiveBayes {
    // Index 0 is no investigation, index 1 is investigate.
    documents: [usize; 2],
    tokens: [usize; 2],
    vocabulary: HashMap<String, [usize; 2]>,
}

impl NaiveBayes {
    fn train(groups: &Groups<'_>) -> Self {
        let mut model = Self::default();
        for items in groups.values() {
            // Train once per event on its first appearance.
            let first = items[0];
            let class = usize::from(first.effective_hour.is_some());
            model.documents[class] += 1;
            for token in words(first.title).split_whitespace() {
                model.tokens[class] += 1;
                model.vocabulary.entry(token.to_owned()).or_default()[class] += 1;
            }
        }
        assert!(model.documents.iter().all(|&count| count > 0));
        model
    }

    fn suggests_investigation(&self, title: &str) -> bool {
        // Multinomial naive Bayes with add-one smoothing and empirical priors.
        // Ignore words unseen in training and break ties toward abstention.
        let mut scores = self.documents.map(|count| (count as f64).ln());
        let denominators = self
            .tokens
            .map(|count| ((count + self.vocabulary.len()) as f64).ln());
        let title = words(title);
        let mut known = false;
        for counts in title
            .split_whitespace()
            .filter_map(|token| self.vocabulary.get(token))
        {
            known = true;
            for class in 0..2 {
                scores[class] += ((counts[class] + 1) as f64).ln() - denominators[class];
            }
        }
        known && scores[1] > scores[0]
    }
}

fn rules(title: &str, observed_at: OffsetDateTime) -> bool {
    let title = quick_xml::escape::escape(title);
    let at = observed_at.format(&Rfc3339).unwrap();
    let rss = format!(
        "<rss version=\"2.0\"><channel><item><title>{title}</title>\
         <link>https://example.invalid/synthetic/weekly</link><pubDate>{at}</pubDate>\
         </item></channel></rss>"
    );
    let feed = parse(Source::Tracker, &rss, observed_at).unwrap();
    assert!(!feed.degraded);
    feed.events
        .iter()
        .any(|event| event.status != Status::Predicted)
}

#[derive(Debug, Default, PartialEq, Eq)]
struct Report {
    missed_resets: usize,
    missed_credits: usize,
    false_positive_groups: usize,
    duplicate_candidates: usize,
    // By group, effective hour minus first selected observation hour.
    lead_hours: BTreeMap<String, i64>,
}

fn evaluate(groups: &Groups<'_>, mut selects: impl FnMut(&Item<'_>) -> bool) -> Report {
    let mut report = Report::default();
    for (&group, items) in groups {
        let mut selected = items.iter().filter(|item| selects(item));
        match (items[0].effective_hour, selected.next()) {
            (Some(effective), Some(first)) => {
                report
                    .lead_hours
                    .insert(group.to_owned(), effective - first.observed_hour);
            }
            (Some(_), None) if items[0].label.is_reset() => report.missed_resets += 1,
            (Some(_), None) => report.missed_credits += 1,
            (None, Some(_)) => report.false_positive_groups += 1,
            (None, None) => {}
        }
        report.duplicate_candidates += selected.count();
    }
    report
}

#[test]
fn synthetic_reset_evaluation() {
    let items = fixture();
    let (train, holdout) = split(&items).unwrap();
    let model = NaiveBayes::train(&train);
    let epoch = utc("2026-12-28T00:00:00Z").unwrap();
    let rule_selects =
        |item: &Item<'_>| rules(item.title, epoch + Duration::hours(item.observed_hour));

    let baseline = evaluate(&holdout, rule_selects);
    let augmented = evaluate(&holdout, |item| {
        rule_selects(item) || model.suggests_investigation(item.title)
    });
    println!(
        "Train: {} groups / {} items, holdout: {} groups / {} items",
        train.len(),
        train.values().map(Vec::len).sum::<usize>(),
        holdout.len(),
        holdout.values().map(Vec::len).sum::<usize>(),
    );
    println!("Rules: {baseline:?}\nRules + classifier: {augmented:?}");
    let indirect = holdout["indirect-dec28"][0];
    assert!(!rule_selects(&indirect), "rules-only control");
    assert_eq!(baseline.missed_resets, 3);
    assert_eq!(baseline.missed_credits, 1);
    assert_eq!(baseline.false_positive_groups, 1);
    assert_eq!(baseline.duplicate_candidates, 1);
    assert_eq!(augmented.missed_resets, 0);
    assert_eq!(augmented.missed_credits, 0);
    assert_eq!(augmented.false_positive_groups, 2);
    assert_eq!(augmented.duplicate_candidates, 2);
    assert_eq!(
        augmented.lead_hours.get("indirect-dec28"),
        Some(&-1),
        "synthetic completion missed or selected at the wrong time"
    );
}

#[test]
fn report_counts_first_detection_and_reposts_by_group() {
    let items = fixture();
    let (_, holdout) = split(&items).unwrap();
    let report = evaluate(&holdout, |item| {
        matches!(item.group, "indirect-dec28" | "coffee-joke")
    });
    assert_eq!(
        report,
        Report {
            missed_resets: 5,
            missed_credits: 2,
            false_positive_groups: 1,
            duplicate_candidates: 1,
            lead_hours: BTreeMap::from([("indirect-dec28".to_owned(), -1)]),
        }
    );
}

#[test]
fn split_rejects_reposts_across_boundary() {
    let items = fixture();
    let mut first = items
        .iter()
        .find(|item| item.group == "indirect-dec28")
        .copied()
        .unwrap();
    let repost = first;
    first.observed_hour = -1;
    assert_eq!(
        split(&[first, repost]).err(),
        Some("event group crosses the time boundary")
    );
}
