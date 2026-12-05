const number = new Intl.NumberFormat("en-US");

export function mountPipeline(section, study) {
  const stages = [...section.querySelectorAll("[data-stage]")];
  for (const button of stages) {
    button.addEventListener("click", () => {
      for (const stage of stages) {
        const active = stage === button;
        stage.setAttribute("aria-pressed", String(active));
        document.getElementById(stage.getAttribute("aria-controls")).hidden = !active;
      }
    });
  }

  const choices = section.querySelector(".pl-choices");
  function selectWindow() {
    const minutes = Number(choices.querySelector("input:checked").value);
    const result = study.cases.find((item) => item.minutes === minutes);
    for (const output of section.querySelectorAll("[data-measure]")) {
      output.textContent = number.format(result[output.dataset.measure]);
    }
    for (const meter of section.querySelectorAll("[data-meter]")) {
      meter.value = result[meter.dataset.meter];
    }
  }
  choices.addEventListener("change", selectWindow);
  selectWindow();
}

export function mountRule(section) {
  const form = section.querySelector(".hs-rule-form");
  const input = form.querySelector("input");
  const output = section.querySelector(".hs-rule-output");
  const status = output.querySelector(".hs-rule-status");
  const explanation = output.querySelector(".hs-rule-explanation");
  const link = output.querySelector("a");
  const submit = form.querySelector("button");

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (submit.disabled || !form.reportValidity()) return;
    const url = "/api/sample-visit?" + new URLSearchParams({ confirm_minutes: input.value });
    submit.disabled = true;
    submit.textContent = "Running…";
    output.setAttribute("aria-busy", "true");
    try {
      const response = await fetch(url);
      if (!response.ok) throw new Error("visit query failed");
      const { visit, confirm_minutes: minutes } = await response.json();
      const span = number.format(visit.observed_span_seconds / 60);
      const confirmed = visit.status === "reconciled";
      status.textContent = confirmed ? "Reconciled" : "Candidate";
      explanation.textContent = "The " + span + "-minute span " +
        (confirmed ? "meets" : "falls short of") + " the " + minutes + "-minute rule.";
      link.href = url;
      link.hidden = false;
    } catch {
      status.textContent = "Rule unavailable";
      explanation.textContent = "The server could not return a result. Run the rule again to retry.";
      link.hidden = true;
    } finally {
      output.removeAttribute("aria-busy");
      submit.disabled = false;
      submit.textContent = "Run rule";
    }
  });
}

export function mountPortQuery(section, ports) {
  if (section.hidden) return;
  const names = new Map(ports.map((port) => [port.id, port.name]));
  const form = section.querySelector("form");
  const select = form.querySelector("select");
  const button = form.querySelector("button");
  const sql = section.querySelector(".pl-sql");
  const message = section.querySelector(".pl-query-message");
  const table = section.querySelector("table");
  const meta = section.querySelector(".pl-query-meta");
  function updateSql() {
    sql.querySelector(".pl-sql-filter").textContent =
      select.value === "all" ? "" : "\nWHERE status = '" + select.value + "'";
  }
  select.addEventListener("change", updateSql);
  updateSql();

  form.addEventListener("submit", async (event) => {
    event.preventDefault();
    if (button.disabled) return;
    const filter = select.value;
    const label = select.selectedOptions[0].textContent;
    button.disabled = select.disabled = true;
    message.textContent = "Spark is reading the visit file and grouping rows by port…";
    table.hidden = true;
    meta.textContent = "";
    try {
      const response = await fetch("/api/spark/ports?" + new URLSearchParams({ status: filter }));
      if (!response.ok) throw new Error("Spark query failed");
      const result = await response.json();
      const rows = table.tBodies[0];
      rows.replaceChildren();
      for (const port of result.ports) {
        const row = rows.insertRow();
        const name = names.get(port.port_id) || port.port_id;
        const cell = row.insertCell();
        if (section.dataset.published === "true") {
          const query = new URLSearchParams({ port: port.port_id });
          if (filter !== "all") query.set("status", filter);
          const link = document.createElement("a");
          link.href = "/results?" + query;
          link.textContent = name;
          cell.append(link);
        } else {
          cell.textContent = name;
        }
        row.insertCell().textContent = number.format(port.visits);
        row.insertCell().textContent = number.format(port.vessels);
      }
      table.hidden = !result.ports.length;
      sql.open = false;
      message.textContent = result.ports.length ? label + " · " + result.elapsed_seconds.toFixed(2) + " s"
        : "No visits match this status.";
      meta.textContent = "Spark " + result.spark_version + " · " + result.master + " · " + result.application_id;
    } catch {
      message.textContent = "The server could not complete the Spark query. Run it again to retry.";
    } finally {
      button.disabled = select.disabled = false;
    }
  });
}
