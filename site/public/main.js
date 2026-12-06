(() => {
  const nav = document.querySelector(".nav");
  const setNavHeight = () =>
    document.documentElement.style.setProperty("--nav-h", nav.offsetHeight + "px");
  new ResizeObserver(setNavHeight).observe(nav);

  const ROWS = 6;
  const slots = document.querySelectorAll(".slot");
  const tuples = document.querySelectorAll(".tuple");
  const count = document.getElementById("row-count");

  const render = (n) => {
    for (const list of [slots, tuples]) {
      list.forEach((el, i) => {
        el.classList.toggle("is-empty", i >= n);
        el.classList.toggle("is-latest", i === n - 1);
      });
    }
    count.textContent = Math.min(n, ROWS);
  };

  const reduceMotion = matchMedia("(prefers-reduced-motion: reduce)");
  let timer = 0;
  const sync = () => {
    clearInterval(timer);
    if (reduceMotion.matches) {
      render(ROWS);
      return;
    }
    let tick = 0;
    render(0);
    timer = setInterval(() => render(++tick % 8), 750);
  };
  reduceMotion.addEventListener("change", sync);
  sync();

  const status = document.getElementById("copy-status");
  let copiedTimer = 0;
  document.querySelectorAll(".copy").forEach((btn) => {
    btn.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(btn.dataset.cmd);
      } catch {
        return;
      }
      clearTimeout(copiedTimer);
      document.querySelectorAll(".copy.is-copied").forEach((b) => {
        b.classList.remove("is-copied");
        b.textContent = "copy";
      });
      btn.classList.add("is-copied");
      btn.textContent = "copied";
      status.textContent = "Copied to clipboard";
      copiedTimer = setTimeout(() => {
        btn.classList.remove("is-copied");
        btn.textContent = "copy";
        status.textContent = "";
      }, 1400);
    });
  });
})();
