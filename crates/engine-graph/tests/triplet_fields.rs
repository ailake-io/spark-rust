use engine_graph::{Edge, Graph, TripletFields};
use serde_json::Value;
use std::collections::BTreeMap;

fn fields(name: &str) -> TripletFields {
    match name {
        "None" => TripletFields::NONE,
        "EdgeOnly" => TripletFields::EDGE_ONLY,
        "Src" => TripletFields::SRC,
        "Dst" => TripletFields::DST,
        "SrcDst" => TripletFields::new(true, true, false),
        "SrcEdge" => TripletFields::new(true, false, true),
        "DstEdge" => TripletFields::new(false, true, true),
        "All" => TripletFields::ALL,
        other => panic!("unexpected TripletFields {other}"),
    }
}

fn selected(value: Option<&String>) -> &str {
    value.map_or("null", String::as_str)
}

fn edge_rows(row: &Value) -> Vec<(i64, i64, String)> {
    let mut edges: Vec<_> = row["edges"]
        .as_array()
        .unwrap()
        .iter()
        .map(|edge| {
            (
                edge[0].as_i64().unwrap(),
                edge[1].as_i64().unwrap(),
                edge[2].as_str().unwrap().to_owned(),
            )
        })
        .collect();
    edges.sort();
    edges
}

fn graph() -> Graph<String, String> {
    Graph::try_new(
        [
            (1, "one".to_owned()),
            (2, "two".to_owned()),
            (3, "three".to_owned()),
            (4, "four".to_owned()),
            (9, "isolated".to_owned()),
        ],
        vec![
            Edge::new(1, 2, "a".to_owned()),
            Edge::new(1, 2, "parallel".to_owned()),
            Edge::new(2, 1, "back".to_owned()),
            Edge::new(2, 2, "self".to_owned()),
            Edge::new(3, 4, "chain".to_owned()),
        ],
    )
    .unwrap()
}

#[test]
fn map_triplets_and_aggregate_messages_match_spark_triplet_fields() {
    let reference: Value =
        serde_json::from_str(include_str!("fixtures/triplet_fields_4_3_0.json")).unwrap();
    let graph = graph();

    for row in reference["map_triplets"].as_array().unwrap() {
        let triplet_fields = fields(row["fields"].as_str().unwrap());
        let mapped = graph.map_triplets_with_fields(triplet_fields, |triplet| {
            format!(
                "{}|{}|{}",
                selected(triplet.src_attr),
                selected(triplet.dst_attr),
                triplet.edge_attr
            )
        });
        let mut edges: Vec<_> = mapped
            .edges()
            .iter()
            .map(|edge| (edge.src_id, edge.dst_id, edge.attr.clone()))
            .collect();
        edges.sort();
        assert_eq!(
            edges,
            edge_rows(row),
            "mapTriplets fields {}",
            row["fields"]
        );
    }

    for row in reference["aggregate_messages"].as_array().unwrap() {
        let triplet_fields = fields(row["fields"].as_str().unwrap());
        let messages = graph.aggregate_messages_with_fields(
            triplet_fields,
            |triplet| {
                let message = format!(
                    "{}|{}|{}",
                    selected(triplet.src_attr),
                    selected(triplet.dst_attr),
                    triplet.edge_attr
                );
                (Some(vec![message.clone()]), Some(vec![message]))
            },
            |mut left, right| {
                left.extend(right);
                left
            },
        );
        let actual: BTreeMap<_, _> = messages
            .collect()
            .into_iter()
            .map(|(id, mut values)| {
                values.sort();
                (id, values)
            })
            .collect();
        let expected: BTreeMap<_, _> = row["vertices"]
            .as_array()
            .unwrap()
            .iter()
            .map(|vertex| {
                let mut values: Vec<_> = vertex[1]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|value| value.as_str().unwrap().to_owned())
                    .collect();
                values.sort();
                (vertex[0].as_i64().unwrap(), values)
            })
            .collect();
        assert_eq!(
            actual, expected,
            "aggregateMessages fields {}",
            row["fields"]
        );
    }

    let empty = Graph::<String, String>::try_new([], Vec::new()).unwrap();
    assert_eq!(
        empty
            .map_triplets_with_fields(TripletFields::ALL, |_| 1)
            .edge_count(),
        0
    );
    assert!(
        empty
            .aggregate_messages_with_fields(
                TripletFields::ALL,
                |_| (Some(1), Some(1)),
                |left, right| left + right,
            )
            .count()
            == 0
    );
    assert_eq!(reference["empty_mapped_edge_count"].as_u64(), Some(0));
    assert_eq!(reference["empty_message_count"].as_u64(), Some(0));
}
