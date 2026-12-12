//! Setting Redis up on an open connection: the login, the database and the first commands.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The login and database selection a client's settings ask of every connection, and
//!   the setup of a command connection: those two, the client library's name and the first `PING`,
//!   sent together and answered together.
//! - **Depends on.** The Redis driver's command encoder, asynchronous RESP parser with its
//!   `combine` decoder and connection settings, `error-stack`, and Tokio's I/O traits.
//! - **Must not know.** How the connection was opened or secured, what bounds its setup in time,
//!   the pool, subscriptions, or what an error reply means for a record.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns Redis's protocol setup of a connection")
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "receives validated client settings")
)]

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests;

use std::io;

use combine::{
    parser::combinator::AnySendSyncPartialState,
    stream::{Decoder, PointerOffset},
};
use error_stack::{Report, ResultExt as _};
use redis::{Cmd, ErrorKind, Pipeline, ProtocolVersion, RedisConnectionInfo, RedisError, Value};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _};

use super::RedisCommandPoolError;

/// The decoder one connection's replies are read through.
pub(super) type RedisDecoder = Decoder<AnySendSyncPartialState, PointerOffset<[u8]>>;

/// The name and version a command connection tells Redis its client library has, which are the
/// driver's own: `CLIENT LIST` shows them.
const DRIVER_NAME: &str = "redis-rs";
const DRIVER_VERSION: &str = "1.8.4";

/// Whose password a login sends.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum LoginUser {
    /// The user the settings name, where they name one.
    Configured,
    /// No user: a server older than Redis 6 takes the password alone.
    Unnamed,
}

/// The first command of a connection set up with `settings`, where they ask for one: `HELLO` over
/// RESP3, and `AUTH` over RESP2 with a password.
pub(super) fn login(settings: &RedisConnectionInfo, user: LoginUser) -> Option<Cmd> {
    if settings.protocol() == ProtocolVersion::RESP3 {
        let mut hello = redis::cmd("HELLO");
        hello.arg(3_u8);
        if let Some(password) = settings.password() {
            hello
                .arg("AUTH")
                .arg(settings.username().unwrap_or("default"))
                .arg(password);
        }
        return Some(hello);
    }
    let password = settings.password()?;
    let mut auth = redis::cmd("AUTH");
    if user == LoginUser::Configured
        && let Some(username) = settings.username()
    {
        auth.arg(username);
    }
    auth.arg(password);
    Some(auth)
}

/// The command that selects the database `settings` name, where it is not the one Redis starts
/// every connection with.
pub(super) fn database(settings: &RedisConnectionInfo) -> Option<Cmd> {
    if settings.db() == 0 {
        return None;
    }
    let mut select = redis::cmd("SELECT");
    select.arg(settings.db());
    Some(select)
}

/// One command connection being set up.
pub(super) struct CommandSetup<'connection, S> {
    stream: &'connection mut S,
    decoder: RedisDecoder,
    settings: &'connection RedisConnectionInfo,
}

/// What Redis answered one sending of the setup.
struct SetupReplies {
    login: Option<Value>,
    database: Option<Value>,
    ping: Value,
}

impl<'connection, S> CommandSetup<'connection, S>
where
    S: AsyncRead + AsyncWrite + Unpin + Send,
{
    pub(super) fn new(
        stream: &'connection mut S,
        settings: &'connection RedisConnectionInfo,
    ) -> Self {
        Self {
            stream,
            decoder: RedisDecoder::new(),
            settings,
        }
    }

    /// Log in, select the database and have Redis answer a `PING`, keeping the reply Redis refused
    /// any of them with.
    pub(super) async fn run(mut self) -> Result<(), Report<RedisCommandPoolError>> {
        let mut replies = self.send(LoginUser::Configured).await?;
        if self.takes_no_user(&replies) {
            replies = self.send(LoginUser::Unnamed).await?;
        }
        for reply in [replies.login, replies.database].into_iter().flatten() {
            reply
                .extract_error()
                .change_context(RedisCommandPoolError::CommandSetup)?;
        }
        Self::check_ping(replies.ping)
    }

    /// Whether Redis refused the login because it takes a password without a user.
    fn takes_no_user(&self, replies: &SetupReplies) -> bool {
        if self.settings.username().is_none() {
            return false;
        }
        let Some(Value::ServerError(error)) = &replies.login else {
            return false;
        };
        error
            .details()
            .is_some_and(|details| details.contains("wrong number of arguments for 'auth' command"))
    }

    /// Send the whole setup at once, so it costs one round trip, and read the reply to each of its
    /// commands.
    async fn send(
        &mut self,
        user: LoginUser,
    ) -> Result<SetupReplies, Report<RedisCommandPoolError>> {
        let login = login(self.settings, user);
        let database = database(self.settings);
        let mut setup = redis::pipe();
        if let Some(login) = &login {
            setup.add_command(login.clone());
        }
        if let Some(database) = &database {
            setup.add_command(database.clone());
        }
        let names_library = !self.settings.skip_set_lib_name();
        if names_library {
            self.name_library(&mut setup);
        }
        setup.cmd("PING");
        self.write(&setup)
            .await
            .change_context(RedisCommandPoolError::CommandSetup)?;
        let login = match login {
            Some(_) => Some(self.reply().await?),
            None => None,
        };
        let database = match database {
            Some(_) => Some(self.reply().await?),
            None => None,
        };
        if names_library {
            // Redis's documentation of CLIENT SETINFO asks clients to ignore its answers: servers
            // before 7.2 do not know the command, and a user may not be allowed to run it.
            for _ in 0..LIBRARY_COMMANDS {
                self.reply().await?;
            }
        }
        let ping = self.reply().await?;
        Ok(SetupReplies {
            login,
            database,
            ping,
        })
    }

    fn name_library(&self, setup: &mut Pipeline) {
        let name = self.settings.lib_name().unwrap_or(DRIVER_NAME);
        let version = self.settings.lib_ver().unwrap_or(DRIVER_VERSION);
        for (attribute, value) in [("LIB-NAME", name), ("LIB-VER", version)] {
            setup.cmd("CLIENT").arg("SETINFO").arg(attribute).arg(value);
        }
    }

    async fn write(&mut self, setup: &Pipeline) -> io::Result<()> {
        self.stream.write_all(&setup.get_packed_pipeline()).await?;
        self.stream.flush().await
    }

    async fn reply(&mut self) -> Result<Value, Report<RedisCommandPoolError>> {
        redis::parse_redis_value_async(&mut self.decoder, &mut *self.stream)
            .await
            .change_context(RedisCommandPoolError::CommandSetup)
    }

    fn check_ping(reply: Value) -> Result<(), Report<RedisCommandPoolError>> {
        let answered = reply
            .extract_error()
            .change_context(RedisCommandPoolError::CommandCheck)?;
        let pong = redis::from_redis_value::<String>(answered)
            .change_context(RedisCommandPoolError::CommandCheck)?;
        check_pong(pong)
    }
}

/// How many commands name the client library.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "CLIENT SETINFO sets LIB-NAME and LIB-VER one at a time"
    )
)]
const LIBRARY_COMMANDS: usize = 2;

/// Redis answers a `PING` without a message with `PONG`.
pub(super) fn check_pong(pong: String) -> Result<(), Report<RedisCommandPoolError>> {
    if pong == "PONG" {
        return Ok(());
    }
    let unexpected = RedisError::from((ErrorKind::UnexpectedReturnType, "ping request", pong));
    Err(Report::new(unexpected).change_context(RedisCommandPoolError::CommandCheck))
}
