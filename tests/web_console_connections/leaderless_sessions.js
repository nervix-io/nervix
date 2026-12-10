// Keep each real session opening. For the first three sessions, replace what follows with the
// same public leaderless ending and let the console reconnect. Then allow the real session.
((path, ending) => {
  const RecordedWebSocket = window.WebSocket;
  let leaderlessSessions = 3;

  class LeaderlessSessions extends RecordedWebSocket {
    constructor(...parameters) {
      super(...parameters);
      if (new URL(this.url).pathname !== path || leaderlessSessions === 0) return;

      let opened = false;
      let ended = false;
      this.addEventListener('message', (event) => {
        if (!event.isTrusted) return;
        if (ended) {
          event.stopImmediatePropagation();
          return;
        }
        if (leaderlessSessions === 0) return;
        if (!opened) {
          opened = true;
          return;
        }
        event.stopImmediatePropagation();
        ended = true;
        leaderlessSessions -= 1;
        const data = new Uint8Array(ending).buffer;
        this.dispatchEvent(new MessageEvent('message', { data }));
      });
    }
  }

  window.WebSocket = LeaderlessSessions;
})(__NERVIX_CONSOLE_SESSION_PATH__, __NERVIX_LEADERLESS_ENDING__);
