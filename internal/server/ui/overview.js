// The overview's filter: buttons that show or hide a service's section, kept
// across visits, and a filter on resource names. Both survive the refresh
// every 2 seconds: the hidden services are an attribute of <main> that CSS
// reads, and the name filter is applied again after each swap.
(() => {
  const main = document.getElementById("overview");
  if (!main) return;
  const key = "stratus.hidden";

  function hidden() {
    return (main.dataset.hidden || "").split(" ").filter(Boolean);
  }

  function save(list) {
    main.dataset.hidden = list.join(" ");
    try { localStorage.setItem(key, main.dataset.hidden); } catch (e) { /* private mode */ }
    paint();
  }

  function paint() {
    const off = hidden();
    for (const chip of main.querySelectorAll(".chip[data-service]")) {
      chip.setAttribute("aria-pressed", String(!off.includes(chip.dataset.service)));
    }
  }

  function filter() {
    const input = main.querySelector('.filterbar input[name="filter"]');
    const q = input ? input.value.trim().toLowerCase() : "";
    for (const card of main.querySelectorAll("#resources .card")) {
      const name = card.querySelector(".card-link");
      card.hidden = q !== "" && !(name && name.textContent.toLowerCase().includes(q));
    }
    for (const section of main.querySelectorAll("#resources .service")) {
      const cards = section.querySelectorAll(".card");
      section.classList.toggle("filtered-out", q !== "" && [...cards].every((c) => c.hidden));
    }
  }

  main.addEventListener("click", (event) => {
    const chip = event.target.closest(".chip");
    if (!chip) return;
    if (chip.hasAttribute("data-all")) return save([]);
    const id = chip.dataset.service;
    const off = hidden();
    // A click with Alt (Option) shows that service alone.
    if (event.altKey) {
      const all = [...main.querySelectorAll(".chip[data-service]")].map((c) => c.dataset.service);
      return save(all.filter((s) => s !== id));
    }
    save(off.includes(id) ? off.filter((s) => s !== id) : [...off, id]);
  });
  main.addEventListener("input", (event) => {
    if (event.target.closest(".filterbar")) filter();
  });
  main.addEventListener("keydown", (event) => {
    // Enter in the name filter must not submit anything.
    if (event.key === "Enter" && event.target.closest(".filterbar")) event.preventDefault();
  });
  document.body.addEventListener("htmx:afterSwap", (event) => {
    if (event.target.id === "resources") filter();
  });
  paint();
  filter();
})();
