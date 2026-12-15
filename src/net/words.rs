//! Splitting one line of interactive input into words.

/// Splits a line on whitespace. Single or double quotes keep spaces inside a
/// word, and a backslash takes the next character as it is. Returns `None` for
/// a quote that is never closed.
pub fn split_words(line: &str) -> Option<Vec<String>> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut in_word = false;
    let mut quote = None;
    let mut chars = line.chars();
    while let Some(c) = chars.next() {
        match (quote, c) {
            (Some(q), c) if c == q => quote = None,
            (Some(_), '\\') => match chars.next() {
                Some(next) => word.push(next),
                None => word.push('\\'),
            },
            (Some(_), c) => word.push(c),
            (None, '\'' | '"') => {
                quote = Some(c);
                in_word = true;
            }
            (None, '\\') => {
                if let Some(next) = chars.next() {
                    word.push(next);
                    in_word = true;
                }
            }
            (None, c) if c.is_whitespace() => {
                if in_word {
                    words.push(std::mem::take(&mut word));
                    in_word = false;
                }
            }
            (None, c) => {
                word.push(c);
                in_word = true;
            }
        }
    }
    if quote.is_some() {
        return None;
    }
    if in_word {
        words.push(word);
    }
    Some(words)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn words(list: &[&str]) -> Option<Vec<String>> {
        Some(list.iter().map(|w| w.to_string()).collect())
    }

    #[test]
    fn words_split_on_any_whitespace() {
        assert_eq!(split_words("  put  a\tb "), words(&["put", "a", "b"]));
        assert_eq!(split_words(""), words(&[]));
        assert_eq!(split_words("   "), words(&[]));
    }

    #[test]
    fn quotes_keep_spaces_and_empty_words() {
        assert_eq!(
            split_words("put greeting \"hello there\""),
            words(&["put", "greeting", "hello there"])
        );
        assert_eq!(split_words("put 'a b' c"), words(&["put", "a b", "c"]));
        assert_eq!(split_words("put k \"\""), words(&["put", "k", ""]));
        assert_eq!(split_words("put \"it's\" x"), words(&["put", "it's", "x"]));
    }

    #[test]
    fn backslashes_escape_the_next_character() {
        assert_eq!(split_words("put a\\ b c"), words(&["put", "a b", "c"]));
        assert_eq!(
            split_words("put \"a\\\"b\" c"),
            words(&["put", "a\"b", "c"])
        );
    }

    #[test]
    fn an_unclosed_quote_is_rejected() {
        assert_eq!(split_words("put \"open"), None);
        assert_eq!(split_words("put 'open"), None);
    }
}
