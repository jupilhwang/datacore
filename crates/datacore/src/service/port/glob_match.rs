// Glob pattern matching with '*', '?' and character classes.

pub fn glob_match(pattern: String, text: String) -> bool {
    glob_match_at(pattern, 0, text, 0)
}

pub fn glob_match_at(pattern: String, pi: isize, text: String, ti: isize) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let mut pi = pi.max(0) as usize;
    let mut ti = ti.max(0) as usize;
    while pi < p.len() {
        match p[pi] {
            b'*' => return match_star(pattern.clone(), pi as isize, text.clone(), ti as isize),
            b'?' => {
                if ti >= t.len() {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
            b'[' => {
                let end = find_bracket_end(pattern.clone(), pi as isize);
                if end < 0 || ti >= t.len() {
                    return false;
                }
                if !match_char_class(pattern.clone(), pi as isize, end, t[ti]) {
                    return false;
                }
                pi = end as usize + 1;
                ti += 1;
            }
            c => {
                if ti >= t.len() || t[ti] != c {
                    return false;
                }
                pi += 1;
                ti += 1;
            }
        }
    }
    ti == t.len()
}

pub fn match_star(pattern: String, pi: isize, text: String, ti: isize) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let mut pi = pi.max(0) as usize + 1;
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    if pi == p.len() {
        return true;
    }
    let mut i = ti.max(0) as usize;
    while i <= t.len() {
        if glob_match_at(pattern.clone(), pi as isize, text.clone(), i as isize) {
            return true;
        }
        i += 1;
    }
    false
}

pub fn find_bracket_end(pattern: String, open: isize) -> isize {
    let p = pattern.as_bytes();
    let mut i = open.max(0) as usize + 1;
    if i < p.len() && (p[i] == b'!' || p[i] == b'^') {
        i += 1;
    }
    if i < p.len() && p[i] == b']' {
        i += 1;
    }
    while i < p.len() {
        if p[i] == b']' {
            return i as isize;
        }
        i += 1;
    }
    -1
}

pub fn match_char_class(pattern: String, start: isize, end: isize, ch: u8) -> bool {
    let p = pattern.as_bytes();
    let mut i = start.max(0) as usize + 1;
    let end = end.max(0) as usize;
    let mut negate = false;
    if i < end && (p[i] == b'!' || p[i] == b'^') {
        negate = true;
        i += 1;
    }
    let mut matched = false;
    while i < end {
        if i + 2 < end && p[i + 1] == b'-' {
            if p[i] <= ch && ch <= p[i + 2] {
                matched = true;
            }
            i += 3;
        } else {
            if p[i] == ch {
                matched = true;
            }
            i += 1;
        }
    }
    if negate {
        !matched
    } else {
        matched
    }
}
