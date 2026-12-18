// `utils.merge` of qs 6.17 with `strictMerge`, on the values of the parent module.

use super::{
    Arr, J, Obj, array_to_object, index_key, is_conflict, is_object, is_overflow, obj_max,
    overflowed, to_i64,
};

/// `limitedPair`: `[first, second]`, an overflow object when `limit` is below 2.
fn limited_pair(first: J, second: J, limit: usize) -> J {
    let pair = Arr::dense([first, second]);
    match limit < 2 {
        true => overflowed(pair),
        false => J::Arr(pair),
    }
}

/// `utils.merge` with `strictMerge`: `source` merged into `target`.
pub(crate) fn merge(target: &mut J, source: J, limit: usize) {
    if matches!(source, J::Str(_)) {
        return merge_string(target, source, limit);
    }
    if matches!(target, J::Str(_)) {
        return merge_into_string(target, source, limit);
    }
    let source_is_array = matches!(source, J::Arr(_));
    // An array merged with an overflow object is merged as an array, by index.
    let unnamed_overflow = matches!(&*target, J::Obj(o) if o.overflow.is_some() && !o.named);
    let overflow_target = match source_is_array {
        false if !is_overflow(&source) || is_conflict(target) => false,
        false if matches!(&*target, J::Arr(_)) => true,
        _ => unnamed_overflow,
    };
    if overflow_target {
        let mut obj = match std::mem::take(target) {
            J::Arr(a) => {
                let max = a.len as i64 - 1;
                let mut o = array_to_object(a);
                o.overflow = Some(max);
                o
            }
            J::Obj(o) => o,
            J::Str(_) => Obj::default(),
        };
        merge_into_overflow(&mut obj, source, limit);
        *target = J::Obj(obj);
        return;
    }
    if let (J::Arr(t), J::Arr(_)) = (&mut *target, &source) {
        let J::Arr(s) = source else { return };
        for (i, item) in s.items {
            match t.items.get_mut(&i) {
                Some(old) if is_object(old) && is_object(&item) => merge(old, item, limit),
                Some(_) => t.push(item),
                None => t.set(i, item),
            }
        }
        if t.len > limit && t.items.len() > limit {
            let all = std::mem::take(t);
            *target = overflowed(all);
        }
        return;
    }
    // The target becomes an object, which takes the keys of the source one by one.
    let mut acc = match std::mem::take(target) {
        J::Obj(o) => o,
        J::Arr(a) => {
            let (conflict, len) = (a.conflict.is_some(), a.len as i64);
            let mut o = array_to_object(a);
            if conflict {
                o.conflict = Some(len - 1);
            }
            o
        }
        J::Str(_) => Obj::default(),
    };
    let (from_overflow, entries) = match source {
        J::Obj(o) => (o.overflow, o.entries()),
        J::Arr(a) => (
            None,
            a.items
                .into_iter()
                .map(|(i, v)| (i.to_string(), v))
                .collect(),
        ),
        J::Str(_) => (None, Vec::new()),
    };
    for (key, value) in entries {
        match acc.get_mut(&key) {
            Some(old) => merge(old, value, limit),
            None => acc.set(&key, value),
        }
        if let (Some(max), None) = (from_overflow, acc.overflow) {
            let top = acc.order.iter().filter_map(|k| index_key(k)).map(to_i64);
            acc.overflow = Some(top.fold(max, i64::max));
        }
        if let Some(max) = acc.overflow {
            acc.named = true;
            if let Some(i) = index_key(&key).filter(|&i| to_i64(i) > max) {
                acc.overflow = Some(to_i64(i));
            }
        }
        if let (Some(max), Some(i)) = (acc.conflict, index_key(&key))
            && to_i64(i) > max
        {
            acc.conflict = Some(to_i64(i));
        }
    }
    *target = J::Obj(acc);
}

/// A string merged into `target`: appended to an array, or a pair with it.
fn merge_string(target: &mut J, source: J, limit: usize) {
    match target {
        J::Arr(t) => {
            if t.len >= limit && t.items.len() >= limit {
                let mut all = std::mem::take(t);
                all.push(source);
                *target = overflowed(all);
            } else {
                t.push(source);
            }
        }
        J::Obj(t) if t.overflow.is_some() => {
            let next = obj_max(t).saturating_add(1);
            t.set(&next.to_string(), source);
            t.overflow = Some(next);
        }
        J::Obj(t) if t.conflict.is_some() => {
            let next = t.conflict.unwrap_or(0).saturating_add(1);
            t.set(&next.to_string(), source);
            t.conflict = Some(next);
        }
        _ => {
            let first = std::mem::take(target);
            let was_object = matches!(first, J::Obj(_));
            *target = match limited_pair(first, source, limit) {
                J::Arr(mut pair) if was_object => {
                    pair.conflict = Some(1);
                    J::Arr(pair)
                }
                other => other,
            };
        }
    }
}

/// An array or object merged into a string: the string goes first.
fn merge_into_string(target: &mut J, source: J, limit: usize) {
    let first = std::mem::take(target);
    if let J::Obj(src) = &source
        && let Some(max) = src.overflow
    {
        let shift = i64::from(src.has("0"));
        let J::Obj(src) = source else { return };
        let mut result = Obj::one("0", first);
        for (key, value) in src.entries() {
            let at = key
                .parse::<i64>()
                .map_or("NaN".to_owned(), |i| i.saturating_add(shift).to_string());
            result.set(&at, value);
        }
        result.overflow = Some(max.saturating_add(shift));
        *target = J::Obj(result);
        return;
    }
    let mut combined = Arr::dense([first]);
    let plain = !matches!(source, J::Arr(_));
    match source {
        J::Arr(a) => a
            .items
            .into_iter()
            .for_each(|(i, v)| combined.set(i + 1, v)),
        other => combined.push(other),
    }
    if combined.items.len() > limit {
        *target = overflowed(combined);
        return;
    }
    if plain {
        combined.conflict = Some(combined.len as i64 - 1);
    }
    *target = J::Arr(combined);
}

/// An array, or overflow object, merged into an overflow object: by index, a taken one gets the
/// value appended after the highest.
fn merge_into_overflow(target: &mut Obj, source: J, limit: usize) {
    let entries = match source {
        J::Obj(o) => o.entries(),
        J::Arr(a) => a
            .items
            .into_iter()
            .map(|(i, v)| (i.to_string(), v))
            .collect(),
        J::Str(_) => Vec::new(),
    };
    for (key, item) in entries {
        match target.get_mut(&key) {
            Some(old) if is_object(old) && is_object(&item) => merge(old, item, limit),
            Some(_) => {
                let next = obj_max(target).saturating_add(1);
                target.set(&next.to_string(), item);
                target.overflow = Some(next);
            }
            None => {
                target.set(&key, item);
                match index_key(&key) {
                    None => target.named = true,
                    Some(i) if to_i64(i) > obj_max(target) => target.overflow = Some(to_i64(i)),
                    Some(_) => {}
                }
            }
        }
    }
}
