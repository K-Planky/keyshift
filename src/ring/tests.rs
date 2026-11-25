use super::*;

fn member(id: &str, vnodes: u32) -> Member {
    Member {
        id: id.into(),
        vnodes: NonZeroU32::new(vnodes).unwrap(),
    }
}

fn members() -> Vec<Member> {
    vec![
        member("node-a", 29),
        member("node-b", 37),
        member("node-c", 41),
    ]
}

fn change<'a>(
    start: u64,
    end: u64,
    before: Option<&'a str>,
    after: Option<&'a str>,
) -> OwnershipChange<'a> {
    OwnershipChange {
        range: HashRange {
            start_exclusive: start,
            end_inclusive: end,
        },
        before,
        after,
    }
}

#[test]
fn seed_zero_hash_vectors() {
    // Reference values from libxxhash's XXH3_64bits_withSeed(bytes, len, 0).
    let all_bytes: Vec<u8> = (0..=u8::MAX).collect();
    for (bytes, expected) in [
        (&b""[..], 0x2d06_8005_38d3_94c2),
        (&b"hello"[..], 0x9555_e855_5c62_dcfd),
        (&[0, 0xff, 0x80, 0, 1][..], 0x5949_f0a7_b952_f0d1),
        (&all_bytes[..], 0x9408_a443_3b95_2d71),
    ] {
        assert_eq!(hash_key(bytes), expected);
    }
    assert_eq!(vnode_position("node-a", 0), 0x71a4_afb0_796e_0179);
    assert_eq!(vnode_position("node-a", 1), 0x154b_5524_2c6c_d77b);
}

#[test]
fn lookup_includes_vnode_position_and_wraps() {
    let ring = Ring::build(vec![member("a", 1), member("b", 1)], |id, _| {
        if id == "a" { 10 } else { 20 }
    })
    .unwrap();
    for (position, expected) in [
        (0, "a"),
        (9, "a"),
        (10, "a"),
        (11, "b"),
        (19, "b"),
        (20, "b"),
        (21, "a"),
        (u64::MAX, "a"),
    ] {
        assert_eq!(ring.owner_at(position), Some(expected), "at {position}");
    }
}

#[test]
fn empty_and_single_position_rings() {
    let empty = Ring::new(vec![]).unwrap();
    let single = Ring::build(vec![member("a", 1)], |_, _| 10).unwrap();
    assert_eq!(empty.owner(b"\0\xff"), None);
    assert!(empty.changes_to(&empty).is_empty());
    let changes = empty.changes_to(&single);
    assert_eq!(changes, [change(10, 10, None, Some("a"))]);
    assert_eq!(single.changes_to(&empty), [change(10, 10, Some("a"), None)]);
    for position in [0, 9, 10, 11, u64::MAX] {
        assert_eq!(empty.owner_at(position), None);
        assert_eq!(single.owner_at(position), Some("a"));
        assert!(changes[0].range.contains(position));
    }
}

#[test]
fn rejects_invalid_ids() {
    assert_eq!(
        Ring::new(vec![member("", 1)]).unwrap_err(),
        RingError::EmptyNodeId
    );
    assert_eq!(
        Ring::new(vec![member("a", 1), member("b", 1), member("a", 2)]).unwrap_err(),
        RingError::DuplicateNodeId("a".into()),
    );
}

#[test]
fn order_does_not_affect_placement_and_counts_are_per_node() {
    let mut reversed = members();
    reversed.reverse();
    let a = Ring::new(members()).unwrap();
    let b = Ring::new(reversed).unwrap();
    assert_eq!(a.members(), b.members());
    assert_eq!(a.positions, b.positions);
    assert!(a.changes_to(&b).is_empty());
    for (index, member) in a.members().iter().enumerate() {
        let points = a
            .positions
            .values()
            .filter(|&&owner| owner == index)
            .count();
        assert_eq!(points, member.vnodes.get() as usize);
    }
}

#[test]
fn position_collision_is_stable_and_loser_can_take_over() {
    let a = member("a", 2);
    let z = member("z", 1);
    let collide = |_: &str, _: u32| 42;
    let ring = Ring::build(vec![z.clone(), a.clone()], collide).unwrap();
    let reordered = Ring::build(vec![a, z.clone()], collide).unwrap();
    let survivor = Ring::build(vec![z], collide).unwrap();

    assert_eq!(ring.members().len(), 2);
    assert_eq!(ring.positions.len(), 1);
    assert_eq!(ring.owner_at(42), Some("a"));
    assert_eq!(reordered.owner_at(42), Some("a"));
    assert!(ring.changes_to(&reordered).is_empty());
    assert_eq!(
        ring.changes_to(&survivor),
        [change(42, 42, Some("a"), Some("z"))]
    );
}

#[test]
fn changed_ranges_preserve_exact_endpoints_and_wraparound() {
    let position = |id: &str, ordinal| match (id, ordinal) {
        ("a", 0) => 10,
        ("b", 0) => 20,
        ("c", 0) => 5,
        ("c", 1) => 15,
        _ => unreachable!(),
    };
    let before = Ring::build(vec![member("a", 1), member("b", 1)], position).unwrap();
    let after = Ring::build(
        vec![member("a", 1), member("b", 1), member("c", 2)],
        position,
    )
    .unwrap();
    let changes = before.changes_to(&after);
    assert_eq!(
        changes,
        [
            change(20, 5, Some("a"), Some("c")),
            change(10, 15, Some("b"), Some("c"))
        ],
    );
    for (position, wrap, linear) in [
        (0, true, false),
        (5, true, false),
        (6, false, false),
        (10, false, false),
        (11, false, true),
        (15, false, true),
        (16, false, false),
        (20, false, false),
        (21, true, false),
        (u64::MAX, true, false),
    ] {
        assert_eq!(changes[0].range.contains(position), wrap, "at {position}");
        assert_eq!(changes[1].range.contains(position), linear, "at {position}");
    }
}

#[test]
fn join_only_moves_keys_to_the_joiner() {
    let before = Ring::new(members()).unwrap();
    let mut next_members = members();
    // Sort the joiner before the existing nodes to catch index-based placement.
    next_members.push(member("node-0", 31));
    let after = Ring::new(next_members).unwrap();
    let changes = before.changes_to(&after);
    assert!(changes.iter().all(|change| change.after == Some("node-0")));
    assert_diff_matches_lookups(&before, &after, &changes);
}

#[test]
fn removal_only_moves_keys_from_the_leaver() {
    let before = Ring::new(members()).unwrap();
    let mut next_members = members();
    next_members.retain(|member| member.id != "node-b");
    let after = Ring::new(next_members).unwrap();
    let changes = before.changes_to(&after);
    assert!(changes.iter().all(|change| change.before == Some("node-b")));
    assert!(changes.iter().any(|change| change.after == Some("node-a")));
    assert!(changes.iter().any(|change| change.after == Some("node-c")));
    assert_diff_matches_lookups(&before, &after, &changes);
}

fn assert_diff_matches_lookups(before: &Ring, after: &Ring, changes: &[OwnershipChange<'_>]) {
    let check = |position, old, new| {
        let mut covering = changes
            .iter()
            .filter(|change| change.range.contains(position));
        assert_eq!(
            covering.next().map(|change| (change.before, change.after)),
            (old != new).then_some((old, new)),
            "different diff and lookup at {position:#018x}",
        );
        assert!(
            covering.next().is_none(),
            "overlapping changes at {position:#018x}"
        );
    };
    // Check both sides of every boundary; sampling keys alone can miss an off-by-one.
    for &p in before
        .positions
        .keys()
        .chain(after.positions.keys())
        .chain([&0, &u64::MAX])
    {
        for p in [p.wrapping_sub(1), p, p.wrapping_add(1)] {
            check(p, before.owner_at(p), after.owner_at(p));
        }
    }

    const KEY_COUNT: u32 = 8192;
    let mut moved = 0;
    for i in 0..KEY_COUNT {
        let key = i.to_be_bytes();
        let old = before.owner(&key);
        let new = after.owner(&key);
        check(hash_key(&key), old, new);
        moved += u32::from(old != new);
    }
    assert!(
        (1..KEY_COUNT).contains(&moved),
        "expected moved and unmoved keys"
    );
}
