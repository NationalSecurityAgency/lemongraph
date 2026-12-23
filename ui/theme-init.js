// Classic blocking script: applies a stored theme before first paint so a dark preference does not flash light.
(function () {
  try {
    var v = localStorage.getItem('lg-ui-theme');
    if (v === 'light' || v === 'dark') document.documentElement.setAttribute('data-theme', v);
  } catch (e) { /* storage blocked: the page follows the system setting */ }
})();
