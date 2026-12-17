// Tell the page three times, right after its first session opened, that the node knows no leader, as
// a node does while an election is open. Every frame the node really sent follows unchanged.
((path, observation) => {
  const RecordedWebSocket = window.WebSocket;
  let told = false;

  class LeaderlessOpening extends RecordedWebSocket {
    constructor(...parameters) {
      super(...parameters);
      if (new URL(this.url).pathname !== path) return;

      let opened = false;
      this.addEventListener('message', (event) => {
        if (!event.isTrusted || told) return;
        if (!opened) {
          opened = true;
          return;
        }
        told = true;
        for (let repeat = 0; repeat < 3; repeat += 1) {
          const data = new Uint8Array(observation).buffer;
          this.dispatchEvent(new MessageEvent('message', { data }));
        }
      });
    }
  }

  window.WebSocket = LeaderlessOpening;
})(__NERVIX_CONSOLE_SESSION_PATH__, __NERVIX_LEADERLESS_OBSERVATION__);
