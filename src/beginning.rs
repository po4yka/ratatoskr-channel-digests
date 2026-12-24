//! The beginning of a text that does not fit whole.

/// The beginning of `text` with at most `max` bytes, or `text` when it fits.
///
/// The cut is at the last end of a line or a sentence, when one is in the second half of `max`
/// bytes, and otherwise between two characters. A larger `max` never gives a shorter beginning.
pub(crate) fn beginning(text: &str, max: usize) -> &str {
    if text.len() <= max {
        return text;
    }
    let mut end = text.floor_char_boundary(max);
    let mut previous = ' ';
    let candidates = text.char_indices().take_while(|(index, _)| *index <= max);
    for (index, character) in candidates {
        let ends_here = character == '\n'
            || (character.is_whitespace() && matches!(previous, '.' | '!' | '?' | '…'));
        if ends_here && !previous.is_whitespace() && index >= max / 2 {
            end = index;
        }
        previous = character;
    }
    text.get(..end).unwrap_or(text)
}

#[cfg(test)]
mod tests {
    use super::beginning;

    #[test]
    fn a_text_is_cut_at_the_last_end_that_fits() {
        for (text, max, expected) in [
            ("It fits.", 8, "It fits."),
            ("One. Two. Three.", 12, "One. Two."),
            ("One. Two. Three.", 9, "One. Two."),
            ("A line\n\nand the next line", 10, "A line"),
            ("Version 1.5 is out now", 10, "Version 1."),
            ("One. A sentence without an end", 20, "One. A sentence with"),
            ("жжж", 5, "жж"),
        ] {
            assert_eq!(beginning(text, max), expected, "{text} at {max}");
        }
    }
}
