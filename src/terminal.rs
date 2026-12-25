//! The questions of the operator command on a terminal.

use std::fmt;
use std::fs::File;
use std::io::{IsTerminal as _, Read as _, Write};
use std::os::fd::AsFd as _;
use std::sync::Arc;

use nix::sys::termios::{LocalFlags, SetArg, Termios, tcgetattr, tcsetattr};
use zeroize::{Zeroize as _, Zeroizing};

use crate::login::{LoginError, LoginPrompt};

/// The longest accepted answer in bytes.
const MAX_ANSWER_BYTES: usize = 1_024;

/// Asks on standard input and writes to standard error. Entered values pass no buffer of the
/// standard library.
pub(crate) struct Terminal<W> {
    input: Arc<File>,
    output: W,
}

impl<W> fmt::Debug for Terminal<W> {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Terminal")
    }
}

impl Terminal<std::io::Stderr> {
    /// Takes the terminal of the process.
    ///
    /// # Errors
    ///
    /// Returns [`LoginError::NoTerminal`] when standard input is something else.
    pub(crate) fn open() -> Result<Self, LoginError> {
        let input = std::io::stdin()
            .as_fd()
            .try_clone_to_owned()
            .map_err(|_| LoginError::NoTerminal)?;
        Self::new(File::from(input), std::io::stderr())
    }
}

impl<W: Write> Terminal<W> {
    fn new(input: File, output: W) -> Result<Self, LoginError> {
        if !input.is_terminal() {
            return Err(LoginError::NoTerminal);
        }
        Ok(Self {
            input: Arc::new(input),
            output,
        })
    }

    fn write(&mut self, text: &str) {
        // Without a working terminal the next answer fails, so nothing is lost here.
        let _ignored = self
            .output
            .write_all(text.as_bytes())
            .and_then(|()| self.output.flush());
    }
}

impl<W: Write + Send> LoginPrompt for Terminal<W> {
    async fn ask(&mut self, question: &str, secret: bool) -> Result<Zeroizing<String>, LoginError> {
        // The echo goes off before the question, so that an early answer is not shown either.
        let silent = secret
            .then(|| Silent::start(Arc::clone(&self.input)))
            .transpose()?;
        self.write(question);
        let input = Arc::clone(&self.input);
        let answer = tokio::task::spawn_blocking(move || read_line(&input))
            .await
            .map_err(|_| LoginError::Cancelled)?;
        if silent.is_some() {
            self.write("\n");
        }
        answer
    }

    fn say(&mut self, text: &str) {
        self.write(text);
        self.write("\n");
    }
}

fn read_line(mut input: &File) -> Result<Zeroizing<String>, LoginError> {
    let mut line = Zeroizing::new(Vec::with_capacity(MAX_ANSWER_BYTES));
    let mut byte = [0_u8; 1];
    loop {
        match input.read(&mut byte) {
            Ok(1) if byte == *b"\n" => break,
            Ok(1) if line.len() < MAX_ANSWER_BYTES => line.extend_from_slice(&byte),
            Err(error) if error.kind() == std::io::ErrorKind::Interrupted => {}
            _ => return Err(LoginError::Cancelled),
        }
    }
    byte.zeroize();
    std::str::from_utf8(&line)
        .map(|text| Zeroizing::new(text.trim_end_matches('\r').to_owned()))
        .map_err(|_| LoginError::Cancelled)
}

/// Keeps the echo of a terminal off until it is dropped, also when the question is interrupted.
struct Silent {
    input: Arc<File>,
    before: Termios,
}

impl Silent {
    fn start(input: Arc<File>) -> Result<Self, LoginError> {
        let before = tcgetattr(&*input).map_err(|_| LoginError::NoTerminal)?;
        let mut silent = before.clone();
        silent.local_flags.remove(LocalFlags::ECHO);
        tcsetattr(&*input, SetArg::TCSANOW, &silent).map_err(|_| LoginError::NoTerminal)?;
        Ok(Self { input, before })
    }
}

impl Drop for Silent {
    fn drop(&mut self) {
        let _ignored = tcsetattr(&*self.input, SetArg::TCSANOW, &self.before);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use nix::pty::openpty;
    use std::time::Duration;

    fn echo(input: &File) -> bool {
        tcgetattr(input).is_ok_and(|state| state.local_flags.contains(LocalFlags::ECHO))
    }

    #[tokio::test]
    async fn a_secret_answer_is_not_shown_and_the_echo_returns()
    -> Result<(), Box<dyn std::error::Error>> {
        let pty = openpty(None, None)?;
        let mut keyboard = File::from(pty.master);
        let mut terminal = Terminal::new(File::from(pty.slave), Vec::new())?;

        keyboard.write_all(b"visible\n")?;
        assert_eq!(terminal.ask("A: ", false).await?.as_str(), "visible");

        let input = Arc::clone(&terminal.input);
        let mut typing = keyboard.try_clone()?;
        let typist = tokio::task::spawn_blocking(move || {
            while echo(&input) {
                std::thread::sleep(Duration::from_millis(1));
            }
            typing.write_all(b"unique secret \n")
        });
        assert_eq!(terminal.ask("B: ", true).await?.as_str(), "unique secret ");
        typist.await??;
        assert!(echo(&terminal.input));

        let mut shown = [0_u8; 256];
        let length = keyboard.read(&mut shown)?;
        let shown = String::from_utf8_lossy(shown.get(..length).ok_or("length")?).into_owned();
        assert!(shown.contains("visible"), "{shown}");
        assert!(!shown.contains("unique"), "{shown}");
        assert_eq!(terminal.output, b"A: B: \n");
        Ok(())
    }

    #[tokio::test]
    async fn an_interrupted_question_returns_the_echo() -> Result<(), Box<dyn std::error::Error>> {
        let pty = openpty(None, None)?;
        let mut keyboard = File::from(pty.master);
        let mut terminal = Terminal::new(File::from(pty.slave), Vec::new())?;
        let input = Arc::clone(&terminal.input);
        let asked =
            tokio::time::timeout(Duration::from_millis(50), terminal.ask("A: ", true)).await;
        assert!(asked.is_err());
        assert!(echo(&input));
        // Ends the read that is still waiting.
        keyboard.write_all(b"\n")?;
        Ok(())
    }

    #[test]
    fn a_file_is_not_a_terminal() -> Result<(), Box<dyn std::error::Error>> {
        let refused = Terminal::new(File::open("/dev/null")?, Vec::new()).err();
        assert_eq!(refused, Some(LoginError::NoTerminal));
        Ok(())
    }
}
