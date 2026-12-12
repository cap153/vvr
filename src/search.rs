//! 名称检索：原文 + 全拼 / 简拼连续匹配，移植自 Rove 的 `search/mod.rs`。

use pinyin::ToPinyinMulti;

/// 一个条目的预计算拼音字段。
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
pub struct PinyinFields {
    pub full: Box<str>,
    /// 简拼。空串表示与 `full` 相同（纯 ASCII 名的快路径）。
    pub abbr: Box<str>,
}

impl PinyinFields {
    fn abbr_str(&self) -> &str {
        if self.abbr.is_empty() {
            &self.full
        } else {
            &self.abbr
        }
    }
}

#[derive(Clone, Debug, Default)]
struct FieldIndicesEntry {
    name_idx: u16,
    abbr_start: u16,
    abbr_end: u16,
    full_start: u16,
    full_end: u16,
}

/// 计算 name 的全拼 / 简拼。
pub fn pinyin_fields(input: &str) -> PinyinFields {
    walk(input, false).0
}

fn indices_for(input: &str) -> Vec<FieldIndicesEntry> {
    walk(input, true).1
}

fn walk(input: &str, collect_indices: bool) -> (PinyinFields, Vec<FieldIndicesEntry>) {
    if input.is_ascii() {
        return (
            PinyinFields {
                full: input.to_ascii_lowercase().into(),
                abbr: Box::default(),
            },
            Vec::new(),
        );
    }

    let mut full = String::with_capacity(input.len() + 8);
    let mut abbr = String::with_capacity(input.len());
    let mut indices = if collect_indices {
        Vec::with_capacity(input.len())
    } else {
        Vec::new()
    };
    let char_len = |s: &str| s.chars().count() as u16;

    for (name_idx, ch) in input.chars().enumerate() {
        let abbr_start = char_len(&abbr);
        let full_start = char_len(&full);
        let mut handled = false;

        if let Some(multi) = ch.to_pinyin_multi() {
            let mut seen_abbr = std::collections::BTreeSet::new();
            let mut pushed = false;
            for py in multi {
                if !pushed {
                    full.push_str(py.plain());
                    pushed = true;
                }
                let letter = py.first_letter();
                if seen_abbr.insert(letter)
                    && let Some(initial) = letter.chars().next()
                {
                    abbr.push(initial);
                }
            }
            if pushed {
                if collect_indices {
                    indices.push(FieldIndicesEntry {
                        name_idx: name_idx as u16,
                        abbr_start,
                        abbr_end: char_len(&abbr),
                        full_start,
                        full_end: char_len(&full),
                    });
                }
                handled = true;
            }
        }

        if !handled {
            full.push(ch.to_ascii_lowercase());
            abbr.push(ch.to_ascii_lowercase());
            if collect_indices {
                indices.push(FieldIndicesEntry {
                    name_idx: name_idx as u16,
                    abbr_start,
                    abbr_end: char_len(&abbr),
                    full_start,
                    full_end: char_len(&full),
                });
            }
        }
    }

    indices.sort_by_key(|e| (e.abbr_start, e.full_start));
    let full = if full.contains('ü') {
        full.replace('ü', "v")
    } else {
        full
    };
    (
        PinyinFields {
            full: full.into(),
            abbr: abbr.into(),
        },
        indices,
    )
}

fn lookup_indices(indices: &[FieldIndicesEntry], idx: usize, abbr: bool) -> Option<usize> {
    let idx = u16::try_from(idx).ok()?;
    let start = |e: &FieldIndicesEntry| {
        if abbr {
            e.abbr_start
        } else {
            e.full_start
        }
    };
    let end = |e: &FieldIndicesEntry| {
        if abbr {
            e.abbr_end
        } else {
            e.full_end
        }
    };
    let pos = indices.partition_point(|e| start(e) <= idx);
    let entry = pos.checked_sub(1).and_then(|p| indices.get(p))?;
    (start(entry) <= idx && idx < end(entry)).then_some(entry.name_idx as usize)
}

/// 查询归一化：转小写，`ü` → `v`。
pub fn normalize_query(q: &str) -> String {
    let lower = q.to_lowercase();
    if lower.contains('ü') {
        lower.replace('ü', "v")
    } else {
        lower
    }
}

pub const SCORE_EXACT: u16 = 900;
pub const SCORE_PREFIX: u16 = 700;
pub const SCORE_WORD: u16 = 550;
pub const SCORE_CONTAINS: u16 = 420;
pub const SCORE_ABBR_EXACT: u16 = 340;
pub const SCORE_ABBR_PREFIX: u16 = 320;
pub const SCORE_ABBR_CONTAINS: u16 = 300;
const SCORE_PINYIN_EXACT: u16 = 620;
const SCORE_PINYIN_PREFIX: u16 = 600;
const SCORE_PINYIN_CONTAINS: u16 = 500;
const SCORE_BOUNDARY: u16 = 30;

fn rank_bonus(is_dir: bool, name_chars: usize) -> u16 {
    let short = 24usize.saturating_sub(name_chars) as u16;
    (if is_dir { 40 } else { 0 }) + short
}

fn word_start(hay: &str, pos: usize) -> bool {
    hay[..pos]
        .chars()
        .next_back()
        .is_none_or(|c| !c.is_alphanumeric())
}

fn boundary_after(hay: &str, byte_end: usize) -> bool {
    match hay[byte_end..].chars().next() {
        None => true,
        Some(c) => !c.is_alphanumeric(),
    }
}

fn substring_tier(hay: &str, q: &str) -> u16 {
    let Some(pos) = hay.find(q) else {
        return 0;
    };
    if pos == 0 {
        if hay.len() == q.len() {
            SCORE_EXACT
        } else if boundary_after(hay, pos + q.len()) {
            SCORE_PREFIX + SCORE_BOUNDARY
        } else {
            SCORE_PREFIX
        }
    } else if word_start(hay, pos) {
        SCORE_WORD
    } else {
        SCORE_CONTAINS
    }
}

fn abbr_tier(abbr: &str, q: &str) -> u16 {
    let Some(pos) = abbr.find(q) else {
        return 0;
    };
    if pos == 0 {
        if abbr.len() == q.len() {
            SCORE_ABBR_EXACT
        } else {
            SCORE_ABBR_PREFIX
        }
    } else {
        SCORE_ABBR_CONTAINS
    }
}

struct PinyinHit {
    start: usize,
    end: usize,
}

const PINYIN_MAX_QUERY: usize = 48;

fn for_each_reading(ch: char, f: &mut impl FnMut(&str)) {
    if let Some(multi) = ch.to_pinyin_multi() {
        for py in multi {
            f(py.plain());
        }
        let mut buf = [0u8; 4];
        f(ch.encode_utf8(&mut buf));
        return;
    }
    let folded = match ch {
        'A'..='Z' => ch.to_ascii_lowercase(),
        'ü' | 'Ü' => 'v',
        _ => ch,
    };
    let mut buf = [0u8; 4];
    f(folded.encode_utf8(&mut buf));
}

fn letter_bits(s: &str) -> u32 {
    let mut m = 0u32;
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() {
            m |= 1u32 << ((b.to_ascii_lowercase() as u32) & 31);
        }
    }
    m
}

fn eat(q: &[char], j: usize, r: &str) -> Option<usize> {
    let mut k = j;
    for rc in r.chars() {
        if q.get(k) != Some(&rc) {
            return None;
        }
        k += 1;
    }
    Some(k)
}

fn pinyin_match(name: &str, query: &str, full: &str) -> Option<PinyinHit> {
    if query.is_empty() || !query.is_ascii() || full.is_empty() {
        return None;
    }
    let n = query.chars().count();
    if n > PINYIN_MAX_QUERY {
        return None;
    }
    let mut want = 0u32;
    for b in query.bytes() {
        if b.is_ascii_alphanumeric() {
            want |= 1u32 << ((b as u32) & 31);
        }
    }
    let mut have = letter_bits(full);
    if !name.is_ascii() {
        for ch in name.chars() {
            if ch.is_ascii() {
                let b = ch.to_ascii_lowercase() as u32;
                if (b as u8).is_ascii_alphanumeric() {
                    have |= 1u32 << (b & 31);
                }
            } else {
                for_each_reading(ch, &mut |r| have |= letter_bits(r));
            }
            if want & !have == 0 {
                break;
            }
        }
    }
    if want & !have != 0 {
        return None;
    }
    let q: Vec<char> = query.chars().collect();
    let q = &q[..];
    let full_bit: u64 = 1 << n;
    let mut any_reach: u64 = 1;
    let mut any_start = [0u16; PINYIN_MAX_QUERY + 1];
    let mut prefix_reach: u64 = 1;
    let mut hit: Option<(usize, usize)> = None;

    for (i, ch) in name.chars().enumerate() {
        let mut next_any: u64 = 1;
        let mut next_start = [0u16; PINYIN_MAX_QUERY + 1];
        next_start[0] = (i + 1) as u16;
        for_each_reading(ch, &mut |r| {
            let mut bits = any_reach;
            while bits != 0 {
                let j = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                if let Some(k) = eat(q, j, r)
                    && k <= PINYIN_MAX_QUERY
                {
                    next_any |= 1 << k;
                    next_start[k] = if j == 0 { i as u16 } else { any_start[j] };
                }
            }
        });
        any_reach = next_any;
        any_start = next_start;

        let mut next_prefix: u64 = 0;
        if prefix_reach != 0 {
            for_each_reading(ch, &mut |r| {
                let mut bits = prefix_reach;
                while bits != 0 {
                    let j = bits.trailing_zeros() as usize;
                    bits &= bits - 1;
                    if let Some(k) = eat(q, j, r)
                        && k <= PINYIN_MAX_QUERY
                    {
                        next_prefix |= 1 << k;
                    }
                }
            });
        }
        prefix_reach = next_prefix;

        if hit.is_none() && any_reach & full_bit != 0 {
            hit = Some((any_start[n] as usize, i + 1));
        }
        if prefix_reach & full_bit != 0 {
            return Some(PinyinHit {
                start: 0,
                end: i + 1,
            });
        }
    }
    hit.map(|(start, end)| PinyinHit { start, end })
}

fn pinyin_tier(name: &str, q: &str, full: &str) -> u16 {
    let Some(hit) = pinyin_match(name, q, full) else {
        return 0;
    };
    let total = name.chars().count();
    if hit.start == 0 {
        if hit.end >= total {
            SCORE_PINYIN_EXACT
        } else {
            SCORE_PINYIN_PREFIX
        }
    } else {
        SCORE_PINYIN_CONTAINS
    }
}

fn literal_tier(name: &str, q: &str) -> u16 {
    let needs_fold = name.chars().any(|c| c.is_uppercase()) || name.contains('ü');
    if !needs_fold {
        return substring_tier(name, q);
    }
    let lower = name.to_lowercase();
    if lower.contains('ü') {
        substring_tier(&lower.replace('ü', "v"), q)
    } else {
        substring_tier(&lower, q)
    }
}

fn word_tier(name: &str, abbr: &str, full: &str, q: &str) -> u16 {
    let literal = if q.is_ascii() {
        substring_tier(full, q)
    } else {
        literal_tier(name, q)
    };
    if literal >= SCORE_PINYIN_EXACT {
        return literal;
    }
    let pinyin_score = if name.is_ascii() {
        0
    } else {
        pinyin_tier(name, q, full)
    };
    if pinyin_score > literal {
        return pinyin_score;
    }
    if literal > 0 {
        return literal;
    }
    abbr_tier(abbr, q)
}

fn multi_word_tier(name: &str, abbr: &str, full: &str, q: &str) -> Option<u16> {
    let mut worst = u16::MAX;
    let mut count = 0usize;
    for word in q.split_whitespace() {
        let tier = word_tier(name, abbr, full, word);
        if tier == 0 {
            return None;
        }
        worst = worst.min(tier);
        count += 1;
    }
    (count > 0).then_some(worst)
}

/// 打分（越大越好）：None = 不匹配。
pub fn score_parts_ranked(
    name: &str,
    abbr: &str,
    full: &str,
    query: &str,
    is_dir: bool,
) -> Option<u16> {
    let q = normalize_query(query);
    if q.is_empty() {
        return None;
    }
    let tier = if q.split_whitespace().count() > 1 {
        multi_word_tier(name, abbr, full, &q)?
    } else {
        word_tier(name, abbr, full, q.split_whitespace().next()?)
    };
    if tier == 0 {
        return None;
    }
    Some(tier + rank_bonus(is_dir, name.chars().count()))
}

pub fn score_ranked(name: &str, fields: &PinyinFields, query: &str, is_dir: bool) -> Option<u16> {
    score_parts_ranked(name, fields.abbr_str(), &fields.full, query, is_dir)
}

fn find_in_name(name: &str, q: &str) -> Option<(usize, usize)> {
    let lower = name.to_lowercase();
    let hay = if lower.contains('ü') {
        lower.replace('ü', "v")
    } else {
        lower
    };
    let byte = hay.find(q)?;
    Some((hay[..byte].chars().count(), q.chars().count()))
}

fn highlight_ranges(name: &str, fields: &PinyinFields, query: &str) -> Vec<(usize, usize)> {
    let query = normalize_query(query);
    let total = name.chars().count();
    if query.is_empty() || total == 0 {
        return Vec::new();
    }
    if query.split_whitespace().count() > 1 {
        let mut indices: Vec<usize> = Vec::new();
        for word in query.split_whitespace() {
            for (start, end) in token_ranges(name, fields, word, total) {
                indices.extend(start..end);
            }
        }
        return merge_ranges(indices, total);
    }
    token_ranges(name, fields, &query, total)
}

fn token_ranges(
    name: &str,
    fields: &PinyinFields,
    query: &str,
    total: usize,
) -> Vec<(usize, usize)> {
    if let Some((start, len)) = find_in_name(name, query) {
        return merge_ranges((start..start + len).collect(), total);
    }
    for (field, is_abbr) in [(fields.abbr_str(), true), (&*fields.full, false)] {
        let Some(byte) = field.find(query) else {
            continue;
        };
        let pos = field[..byte].chars().count();
        let table = indices_for(name);
        let len = query.chars().count();
        let mapped: Vec<usize> = (pos..pos + len)
            .filter_map(|i| lookup_indices(&table, i, is_abbr))
            .collect();
        if !mapped.is_empty() {
            return merge_ranges(mapped, total);
        }
    }
    if let Some(hit) = pinyin_match(name, query, &fields.full) {
        return merge_ranges((hit.start..hit.end).collect(), total);
    }
    Vec::new()
}

fn merge_ranges(mut indices: Vec<usize>, total: usize) -> Vec<(usize, usize)> {
    indices.retain(|&i| i < total);
    indices.sort_unstable();
    indices.dedup();
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for i in indices {
        match ranges.last_mut() {
            Some((_, end)) if *end == i => *end = i + 1,
            _ => ranges.push((i, i + 1)),
        }
    }
    ranges
}

fn split_highlight(name: &str, ranges: &[(usize, usize)]) -> Vec<(String, bool)> {
    if ranges.is_empty() {
        return vec![(name.to_string(), false)];
    }
    let mut parts: Vec<(String, bool)> = Vec::new();
    let mut cur = String::new();
    let mut cur_hl = false;
    let mut ri = 0usize;
    for (char_i, ch) in name.chars().enumerate() {
        while ri < ranges.len() && char_i >= ranges[ri].1 {
            ri += 1;
        }
        let in_hl = ri < ranges.len() && char_i >= ranges[ri].0 && char_i < ranges[ri].1;
        if in_hl != cur_hl && !cur.is_empty() {
            parts.push((std::mem::take(&mut cur), cur_hl));
        }
        cur_hl = in_hl;
        cur.push(ch);
    }
    if !cur.is_empty() {
        parts.push((cur, cur_hl));
    }
    parts
}

/// 一步到位：计算命中片段，用于卡片名称高亮。
pub fn highlight_parts(name: &str, fields: &PinyinFields, query: &str) -> Vec<(String, bool)> {
    split_highlight(name, &highlight_ranges(name, fields, query))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pinyin_full_abbr_and_heteronym() {
        let f = pinyin_fields("网易云音乐");
        assert!(score_ranked("网易云音乐", &f, "wangyiyun", false).is_some());
        assert!(score_ranked("网易云音乐", &f, "wyyy", false).is_some());
        assert!(score_ranked("网易云音乐", &f, "yinyue", false).is_some());
        let parts = highlight_parts("网易云音乐", &f, "yinyue");
        assert!(parts.iter().any(|(_, hl)| *hl));
    }

    #[test]
    fn ascii_is_case_insensitive() {
        let f = pinyin_fields("Snow");
        assert!(score_ranked("Snow", &f, "sn", false).is_some());
        let parts = highlight_parts("Snow", &f, "SN");
        assert_eq!(parts.iter().map(|(t, _)| t.as_str()).collect::<String>(), "Snow");
        assert!(parts.iter().any(|(_, hl)| *hl));
    }

    #[test]
    fn partial_creator_hit_keeps_rest_unhighlighted() {
        let f = pinyin_fields("Spacedog");
        assert_eq!(
            highlight_parts("Spacedog", &f, "Space"),
            vec![("Space".to_string(), true), ("dog".to_string(), false)]
        );
    }
}
