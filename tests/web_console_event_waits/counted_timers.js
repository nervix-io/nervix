// Counts the timer callbacks the browser runs for the page, and the one-shot timers the page arms.
// A page that looks again at something on a timer of its own arms one for every look; a display the
// page redraws at a fixed cadence runs on one interval.
(() => {
  const counts = { fired: 0, armedOnce: 0 };
  const armOnce = window.setTimeout.bind(window);
  const armInterval = window.setInterval.bind(window);
  const counted = (callback) => (...values) => {
    counts.fired += 1;
    return callback(...values);
  };

  window.setTimeout = (callback, ...parameters) => {
    counts.armedOnce += 1;
    return armOnce(counted(callback), ...parameters);
  };
  window.setInterval = (callback, ...parameters) => armInterval(counted(callback), ...parameters);
  Object.defineProperty(window, '__nervixTimers', {
    value: Object.freeze({ read: () => [counts.fired, counts.armedOnce] }),
  });
})();
