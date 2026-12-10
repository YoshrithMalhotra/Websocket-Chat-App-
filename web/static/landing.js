// Renders the pricing table from the live plan definitions.
const fmt = (n) => n.toLocaleString();
const days = (s) => `${Math.round(s / 86400)} days`;

async function plans() {
  const el = document.getElementById("plans");
  try {
    const res = await fetch("/v1/plans");
    const { plans } = await res.json();
    el.replaceChildren(
      ...plans.map((p, i) => {
        const card = document.createElement("div");
        card.className = "card plan" + (i === 1 ? " featured" : "");
        card.innerHTML = `<h3></h3><div class="price"></div><ul>
          <li>${fmt(p.messages_per_month)} messages / month</li>
          <li>${fmt(p.max_queues)} queues</li>
          <li>Up to ${days(p.max_retention_seconds)} retention</li>
          <li>Dead-letter queues and retries</li>
          <li>Live metrics dashboard</li></ul>
          <a class="btn ${i === 1 ? "btn-primary" : ""}" href="/app/#/signup">${p.price_usd_per_month ? "Get started" : "Start free"}</a>`;
        card.querySelector("h3").textContent = p.name;
        card.querySelector(".price").innerHTML = p.price_usd_per_month ? `$${p.price_usd_per_month}<span> / month</span>` : `$0<span> / month</span>`;
        return card;
      }),
    );
  } catch {
    el.textContent = "Pricing is unavailable right now.";
  }
}
plans();
