() => {
  const prompt = document.querySelector(".prompt-row");
  const files = [
    ...performance.getEntriesByType("navigation"),
    ...performance.getEntriesByType("resource"),
  ].map((file) => ({
    path: new URL(file.name).pathname,
    status: file.responseStatus,
    bytes: file.decodedBodySize,
    started: Math.round(file.startTime),
    answered: Math.round(file.responseStart),
    ended: Math.round(file.responseEnd),
  }));
  return {
    connections: window.__nervixConsoleConnections.record(),
    held_frames: window.__nervixInitialSession.pending(),
    page: {
      age: Math.round(performance.now()),
      ready: document.readyState,
      files,
      errors: window.__nervixConsoleConnections.errors(),
    },
    prompt: {
      text: prompt?.textContent,
      visible: !!prompt?.getClientRects().length,
      disabled: prompt?.querySelector("input")?.disabled,
    },
    terminal: document.querySelector(".terminal")?.textContent,
  };
}
