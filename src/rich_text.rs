//! The plain text of a rich message.
//!
//! A rich message keeps its text in blocks, and its plain text field is empty. Text becomes plain
//! text in reading order. Formatting, media, buttons and links to other pages are left out, and
//! their captions stay.

use grammers_client::tl::enums::{
    PageBlock, PageCaption, PageListItem, PageListOrderedItem, PageTableRow, RichMessage, RichText,
};

/// The deepest nesting of blocks and texts that is read.
const MAX_DEPTH: usize = 64;

/// The text of a post, and whether some of it is missing.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct PostText {
    /// The text that Telegram gave, as plain text.
    pub text: String,
    /// Whether the post has text that is not in `text`.
    pub truncated: bool,
}

/// Renders `message` with an empty line between two blocks.
pub(crate) fn plain_text(message: &RichMessage) -> PostText {
    let RichMessage::Message(message) = message;
    let mut reader = Reader {
        truncated: message.part,
    };
    let text = reader.blocks(&message.blocks, 0);
    PostText {
        text,
        truncated: reader.truncated,
    }
}

struct Reader {
    truncated: bool,
}

impl Reader {
    fn blocks(&mut self, blocks: &[PageBlock], depth: usize) -> String {
        join(
            blocks
                .iter()
                .map(|block| self.block(block, depth))
                .collect(),
            "\n\n",
        )
    }

    fn block(&mut self, block: &PageBlock, depth: usize) -> String {
        if depth > MAX_DEPTH {
            self.truncated = true;
            return String::new();
        }
        let next = depth + 1;
        match block {
            PageBlock::Title(block) => self.text(&block.text, next),
            PageBlock::Subtitle(block) => self.text(&block.text, next),
            PageBlock::AuthorDate(block) => self.text(&block.author, next),
            PageBlock::Header(block) => self.text(&block.text, next),
            PageBlock::Subheader(block) => self.text(&block.text, next),
            PageBlock::Paragraph(block) => self.text(&block.text, next),
            PageBlock::Preformatted(block) => self.text(&block.text, next),
            PageBlock::Footer(block) => self.text(&block.text, next),
            PageBlock::Kicker(block) => self.text(&block.text, next),
            PageBlock::Heading1(block) => self.text(&block.text, next),
            PageBlock::Heading2(block) => self.text(&block.text, next),
            PageBlock::Heading3(block) => self.text(&block.text, next),
            PageBlock::Heading4(block) => self.text(&block.text, next),
            PageBlock::Heading5(block) => self.text(&block.text, next),
            PageBlock::Heading6(block) => self.text(&block.text, next),
            PageBlock::Math(block) => block.source.trim().to_owned(),
            PageBlock::List(block) => self.list(&block.items, next),
            PageBlock::OrderedList(block) => {
                let step = if block.reversed { -1 } else { 1 };
                let last = i32::try_from(block.items.len()).unwrap_or(i32::MAX);
                let first = block.start.unwrap_or(if block.reversed { last } else { 1 });
                self.ordered_list(&block.items, (first, step), next)
            }
            PageBlock::Blockquote(block) => {
                let text = self.text(&block.text, next);
                join(vec![text, self.text(&block.caption, next)], "\n")
            }
            PageBlock::Pullquote(block) => {
                let text = self.text(&block.text, next);
                join(vec![text, self.text(&block.caption, next)], "\n")
            }
            PageBlock::BlockquoteBlocks(block) => {
                let text = self.blocks(&block.blocks, next);
                join(vec![text, self.text(&block.caption, next)], "\n")
            }
            PageBlock::Details(block) => {
                let title = self.text(&block.title, next);
                join(vec![title, self.blocks(&block.blocks, next)], "\n\n")
            }
            PageBlock::Table(block) => {
                let mut lines = vec![self.text(&block.title, next)];
                lines.extend(block.rows.iter().map(|row| self.row(row, next)));
                join(lines, "\n")
            }
            PageBlock::Cover(block) => self.block(&block.cover, next),
            PageBlock::Collage(block) => {
                let items = self.blocks(&block.items, next);
                join(vec![items, self.caption(&block.caption, next)], "\n\n")
            }
            PageBlock::Slideshow(block) => {
                let items = self.blocks(&block.items, next);
                join(vec![items, self.caption(&block.caption, next)], "\n\n")
            }
            PageBlock::EmbedPost(block) => {
                let text = self.blocks(&block.blocks, next);
                let caption = self.caption(&block.caption, next);
                join(vec![block.author.trim().to_owned(), text, caption], "\n\n")
            }
            PageBlock::Photo(block) => self.caption(&block.caption, next),
            PageBlock::Video(block) => self.caption(&block.caption, next),
            PageBlock::Audio(block) => self.caption(&block.caption, next),
            PageBlock::Document(block) => self.caption(&block.caption, next),
            PageBlock::Embed(block) => self.caption(&block.caption, next),
            PageBlock::Map(block) => self.caption(&block.caption, next),
            PageBlock::Divider
            | PageBlock::Anchor(_)
            | PageBlock::Channel(_)
            | PageBlock::RelatedArticles(_)
            | PageBlock::ButtonRow(_)
            | PageBlock::Thinking(_)
            | PageBlock::InputPageBlockMap(_) => String::new(),
            PageBlock::Unsupported => {
                self.truncated = true;
                String::new()
            }
        }
    }

    fn list(&mut self, items: &[PageListItem], depth: usize) -> String {
        let lines = items
            .iter()
            .map(|item| {
                let text = match item {
                    PageListItem::Text(item) => self.text(&item.text, depth),
                    PageListItem::Blocks(item) => self.blocks(&item.blocks, depth),
                };
                marked("-", &text)
            })
            .collect();
        join(lines, "\n")
    }

    fn ordered_list(
        &mut self,
        items: &[PageListOrderedItem],
        (first, step): (i32, i32),
        depth: usize,
    ) -> String {
        let mut number = first;
        let lines = items
            .iter()
            .map(|item| {
                let (label, value, text) = match item {
                    PageListOrderedItem::Text(item) => {
                        (&item.num, item.value, self.text(&item.text, depth))
                    }
                    PageListOrderedItem::Blocks(item) => {
                        (&item.num, item.value, self.blocks(&item.blocks, depth))
                    }
                };
                number = value.unwrap_or(number);
                let mark = label.clone().unwrap_or_else(|| format!("{number}."));
                number = number.saturating_add(step);
                marked(&mark, &text)
            })
            .collect();
        join(lines, "\n")
    }

    fn row(&mut self, row: &PageTableRow, depth: usize) -> String {
        let PageTableRow::Row(row) = row;
        let cells: Vec<String> = row
            .cells
            .iter()
            .map(|cell| {
                let grammers_client::tl::enums::PageTableCell::Cell(cell) = cell;
                cell.text
                    .as_ref()
                    .map_or_else(String::new, |text| self.text(text, depth))
            })
            .collect();
        if cells.iter().all(String::is_empty) {
            String::new()
        } else {
            cells.join(" | ")
        }
    }

    fn caption(&mut self, caption: &PageCaption, depth: usize) -> String {
        let PageCaption::Caption(caption) = caption;
        let text = self.text(&caption.text, depth);
        join(vec![text, self.text(&caption.credit, depth)], "\n")
    }

    fn text(&mut self, text: &RichText, depth: usize) -> String {
        let mut out = String::new();
        self.push(text, depth, &mut out);
        out.trim().to_owned()
    }

    fn push(&mut self, text: &RichText, depth: usize, out: &mut String) {
        if depth > MAX_DEPTH {
            self.truncated = true;
            return;
        }
        let inner = match text {
            RichText::TextEmpty | RichText::TextImage(_) => return,
            RichText::TextPlain(text) => return out.push_str(&text.text),
            RichText::TextMath(text) => return out.push_str(&text.source),
            RichText::TextCustomEmoji(text) => return out.push_str(&text.alt),
            RichText::TextConcat(text) => {
                for part in &text.texts {
                    self.push(part, depth + 1, out);
                }
                return;
            }
            RichText::TextBold(text) => &text.text,
            RichText::TextItalic(text) => &text.text,
            RichText::TextUnderline(text) => &text.text,
            RichText::TextStrike(text) => &text.text,
            RichText::TextFixed(text) => &text.text,
            RichText::TextUrl(text) => &text.text,
            RichText::TextEmail(text) => &text.text,
            RichText::TextSubscript(text) => &text.text,
            RichText::TextSuperscript(text) => &text.text,
            RichText::TextMarked(text) => &text.text,
            RichText::TextPhone(text) => &text.text,
            RichText::TextAnchor(text) => &text.text,
            RichText::TextSpoiler(text) => &text.text,
            RichText::TextMention(text) => &text.text,
            RichText::TextHashtag(text) => &text.text,
            RichText::TextBotCommand(text) => &text.text,
            RichText::TextCashtag(text) => &text.text,
            RichText::TextAutoUrl(text) => &text.text,
            RichText::TextAutoEmail(text) => &text.text,
            RichText::TextAutoPhone(text) => &text.text,
            RichText::TextBankCard(text) => &text.text,
            RichText::TextMentionName(text) => &text.text,
            RichText::TextDate(text) => &text.text,
            RichText::TextDiff(text) => &text.text,
            RichText::TextButton(text) => &text.text,
            RichText::TextTonAddress(text) => &text.text,
        };
        self.push(inner, depth + 1, out);
    }
}

fn marked(mark: &str, text: &str) -> String {
    if text.is_empty() {
        String::new()
    } else {
        format!("{mark} {text}")
    }
}

fn join(mut parts: Vec<String>, separator: &str) -> String {
    parts.retain(|part| !part.is_empty());
    parts.join(separator)
}

#[cfg(test)]
mod tests {
    use grammers_client::tl::{enums, types};

    use super::*;

    fn plain(text: &str) -> RichText {
        types::TextPlain {
            text: text.to_owned(),
        }
        .into()
    }

    fn paragraph(text: RichText) -> PageBlock {
        types::PageBlockParagraph { text }.into()
    }

    fn caption(text: &str) -> PageCaption {
        types::PageCaption {
            text: plain(text),
            credit: RichText::TextEmpty,
        }
        .into()
    }

    fn message(part: bool, blocks: Vec<PageBlock>) -> RichMessage {
        types::RichMessage {
            rtl: false,
            part,
            blocks,
            photos: Vec::new(),
            documents: Vec::new(),
        }
        .into()
    }

    fn item(text: &str) -> PageListItem {
        types::PageListItemText {
            checkbox: false,
            checked: false,
            text: plain(text),
        }
        .into()
    }

    fn numbered(text: &str) -> PageListOrderedItem {
        types::PageListOrderedItemText {
            checkbox: false,
            checked: false,
            num: None,
            text: plain(text),
            value: None,
            r#type: None,
        }
        .into()
    }

    fn cell(text: &str) -> enums::PageTableCell {
        types::PageTableCell {
            header: false,
            align_center: false,
            align_right: false,
            valign_middle: false,
            valign_bottom: false,
            text: Some(plain(text)),
            colspan: None,
            rowspan: None,
        }
        .into()
    }

    #[test]
    fn blocks_become_text_in_reading_order() {
        let formatted: RichText = types::TextConcat {
            texts: vec![
                plain("Read "),
                types::TextBold {
                    text: types::TextUrl {
                        text: plain("this page"),
                        url: "https://example.invalid/".to_owned(),
                        webpage_id: 0,
                    }
                    .into(),
                }
                .into(),
                plain("."),
            ],
        }
        .into();
        let rich = message(
            false,
            vec![
                types::PageBlockHeading1 {
                    text: plain("Heading"),
                }
                .into(),
                paragraph(formatted),
                PageBlock::Divider,
                types::PageBlockList {
                    items: vec![item("one"), item("two")],
                }
                .into(),
                types::PageBlockOrderedList {
                    reversed: false,
                    items: vec![numbered("first"), numbered("second")],
                    start: Some(3),
                    r#type: None,
                }
                .into(),
            ],
        );
        assert_eq!(
            plain_text(&rich),
            PostText {
                text: "Heading\n\nRead this page.\n\n- one\n- two\n\n3. first\n4. second"
                    .to_owned(),
                truncated: false,
            }
        );
    }

    #[test]
    fn tables_captions_and_nested_blocks_keep_their_text() {
        let rich = message(
            false,
            vec![
                types::PageBlockTable {
                    bordered: false,
                    striped: false,
                    compact: false,
                    title: RichText::TextEmpty,
                    rows: vec![
                        types::PageTableRow {
                            cells: vec![cell("a"), cell("b")],
                        }
                        .into(),
                    ],
                }
                .into(),
                types::PageBlockPhoto {
                    spoiler: false,
                    photo_id: 1,
                    caption: caption("What the picture shows"),
                    url: None,
                    webpage_id: None,
                }
                .into(),
                types::PageBlockDetails {
                    open: false,
                    blocks: vec![paragraph(plain("Hidden text"))],
                    title: plain("More"),
                }
                .into(),
            ],
        );
        assert_eq!(
            plain_text(&rich),
            PostText {
                text: "a | b\n\nWhat the picture shows\n\nMore\n\nHidden text".to_owned(),
                truncated: false,
            }
        );
    }

    #[test]
    fn missing_text_is_named() {
        let blocks = || vec![paragraph(plain("The begin"))];
        assert!(!plain_text(&message(false, blocks())).truncated);
        assert!(plain_text(&message(true, blocks())).truncated);
        let mut unknown = blocks();
        unknown.push(PageBlock::Unsupported);
        assert_eq!(
            plain_text(&message(false, unknown)),
            PostText {
                text: "The begin".to_owned(),
                truncated: true,
            }
        );
        let mut deep = plain("deep");
        for _ in 0..=MAX_DEPTH {
            deep = types::TextBold { text: deep }.into();
        }
        assert!(plain_text(&message(false, vec![paragraph(deep)])).truncated);
    }
}
