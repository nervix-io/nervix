// From now on every request the page makes with the credentials it was opened with carries
// credentials no node accepts, as if the operator's account had been closed. The node itself refuses
// them, on the session's upgrade and on the console's credential check alike. Requests with any other
// credentials, such as those of a new sign-in, pass unchanged.
() => {
  const opened = new URL(window.location.href).searchParams.get("auth");
  const refused = window.btoa("closed_account:closed-password");

  const present = (address) => {
    const url = new URL(address, window.location.href);
    if (url.searchParams.get("auth") !== opened) {
      return String(address);
    }
    url.searchParams.set("auth", refused);
    return url.toString();
  };

  const OpenedWebSocket = window.WebSocket;
  window.WebSocket = class extends OpenedWebSocket {
    constructor(address, ...parameters) {
      super(present(address), ...parameters);
    }
  };

  const openedFetch = window.fetch.bind(window);
  window.fetch = (resource, options) => {
    if (resource instanceof Request) {
      return openedFetch(new Request(present(resource.url), resource), options);
    }
    return openedFetch(present(resource), options);
  };
}
