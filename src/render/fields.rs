use super::*;
pub(super) fn append_spaces(output: &mut String, mut count: usize) {
    const SPACES: &str = "                                                                ";
    while count >= SPACES.len() {
        output.push_str(SPACES);
        count -= SPACES.len();
    }
    output.push_str(&SPACES[..count]);
}

pub(super) fn append_padded_text(output: &mut String, text: &str, width: usize, right: bool) {
    // Rust's string formatting pads by characters, even though the existing
    // column-width calculation intentionally measures each field in bytes.
    let characters = if text.is_ascii() {
        text.len()
    } else {
        text.chars().count()
    };
    let padding = width.saturating_sub(characters);
    if right {
        append_spaces(output, padding);
    }
    output.push_str(text);
    if !right {
        append_spaces(output, padding);
    }
}

pub(super) fn append_painted_text(
    output: &mut String,
    style: nu_ansi_term::Style,
    text: &str,
    enabled: bool,
) {
    if enabled {
        let _ = write!(output, "{}", style.paint(text));
    } else {
        output.push_str(text);
    }
}

pub(super) fn append_painted_char(
    output: &mut String,
    style: nu_ansi_term::Style,
    value: char,
    enabled: bool,
) {
    let mut encoded = [0; 4];
    append_painted_text(output, style, value.encode_utf8(&mut encoded), enabled);
}

pub(super) fn append_size(
    output: &mut String,
    text: &str,
    bytes: u64,
    width: usize,
    enabled: bool,
) {
    let field = fsx::terminal::size_field(text, bytes, enabled);
    write!(output, "{field:>width$}").expect("writing to String");
}

pub(super) fn append_styled_field(
    output: &mut String,
    text: &str,
    width: usize,
    right: bool,
    style: nu_ansi_term::Style,
    enabled: bool,
) {
    if enabled {
        let _ = write!(output, "{}", style.prefix());
    }
    append_padded_text(output, text, width, right);
    if enabled {
        let _ = write!(output, "{}", style.suffix());
    }
}

const PERMISSION_BITS: [(u32, u32, char); 9] = [
    (0o400, 0, 'r'),
    (0o200, 0, 'w'),
    (0o100, 0o4000, 'x'),
    (0o040, 0, 'r'),
    (0o020, 0, 'w'),
    (0o010, 0o2000, 'x'),
    (0o004, 0, 'r'),
    (0o002, 0, 'w'),
    (0o001, 0o1000, 'x'),
];

pub(super) struct PermissionStyleFragments {
    normal: [String; 9],
    special: [[String; 2]; 3],
    dash: String,
}

impl PermissionStyleFragments {
    pub(super) fn new() -> Self {
        let styles = [
            nu_ansi_term::Color::LightYellow.bold(),
            nu_ansi_term::Color::LightRed.bold(),
            nu_ansi_term::Color::LightGreen.bold(),
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(180, 180, 120).normal(),
            nu_ansi_term::Color::Rgb(190, 120, 120).normal(),
            nu_ansi_term::Color::Rgb(120, 180, 120).normal(),
        ];
        let normal = std::array::from_fn(|index| {
            let mut encoded = [0; 4];
            let symbol: &str = PERMISSION_BITS[index].2.encode_utf8(&mut encoded);
            styles[index].paint(symbol).to_string()
        });
        let special = std::array::from_fn(|index| {
            let style = styles[index * 3 + 2];
            if index == 2 {
                [style.paint("T").to_string(), style.paint("t").to_string()]
            } else {
                [style.paint("S").to_string(), style.paint("s").to_string()]
            }
        });
        Self {
            normal,
            special,
            dash: nu_ansi_term::Color::Fixed(236).paint("-").to_string(),
        }
    }
}

pub(super) fn append_permissions(
    output: &mut String,
    mode: u32,
    styles: Option<&PermissionStyleFragments>,
) {
    for (index, &(mask, special_mask, normal)) in PERMISSION_BITS.iter().enumerate() {
        let set = mode & mask != 0;
        let special = special_mask != 0 && mode & special_mask != 0;
        if let Some(styles) = styles {
            output.push_str(if special {
                &styles.special[index / 3][usize::from(set)]
            } else if set {
                &styles.normal[index]
            } else {
                &styles.dash
            });
        } else {
            output.push(if special {
                match (special_mask, set) {
                    (0o1000, false) => 'T',
                    (0o1000, true) => 't',
                    (_, false) => 'S',
                    (_, true) => 's',
                }
            } else if set {
                normal
            } else {
                '-'
            });
        }
    }
}

pub(crate) fn get_file_type_char(metadata: &fs::Metadata) -> char {
    let file_type = metadata.file_type();
    if file_type.is_dir() {
        'd'
    } else if file_type.is_symlink() {
        'l'
    } else if file_type.is_fifo() {
        'p'
    } else if file_type.is_socket() {
        's'
    } else if file_type.is_block_device() {
        'b'
    } else if file_type.is_char_device() {
        'c'
    } else {
        '-'
    }
}

pub(super) fn append_mode(
    out: &mut String,
    metadata: &fs::Metadata,
    path: &Path,
    ctx: &Context,
    styles: Option<&PermissionStyleFragments>,
) {
    let type_char = get_file_type_char(metadata);
    match type_char {
        'd' => append_lscolors_text(out, "d", path, metadata, ctx),
        'l' => append_painted_text(
            out,
            nu_ansi_term::Color::LightCyan.bold(),
            "l",
            ctx.color_enabled,
        ),
        other => append_painted_char(
            out,
            nu_ansi_term::Color::White.bold(),
            other,
            ctx.color_enabled,
        ),
    }
    append_permissions(out, metadata.permissions().mode(), styles);
}
