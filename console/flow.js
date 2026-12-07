export function switchCaseIndex(condition, ref) {
  if (!Number.isInteger(condition?.equals)) return null;
  const path = ref + ".output.branch";
  return condition.path === path || condition.path === "tasks." + path ? condition.equals : null;
}

const directions = { ArrowLeft: [-1, 0], ArrowUp: [0, -1], ArrowRight: [1, 0], ArrowDown: [0, 1] };
const clampPosition = value => Math.max(0, Math.min(2000000, Math.round(value / 8) * 8));
export const virtualCardWidth = 210;
const activeStatus = status => ["RUNNING", "WAITING", "QUEUED"].includes(status);

function pointOnLine(points, fraction) {
  const segments = points.slice(1).map(([x, y], i) => Math.hypot(x - points[i][0], y - points[i][1]));
  let distance = segments.reduce((sum, segment) => sum + segment, 0) * fraction;
  for (let i = 0; i < segments.length; i++) {
    if (distance <= segments[i] && segments[i] !== 0) {
      const [x, y] = points[i];
      const t = distance / segments[i];
      return [x + t * (points[i + 1][0] - x), y + t * (points[i + 1][1] - y)];
    }
    distance -= segments[i];
  }
  return points.at(-1);
}

class BatutaFlow extends HTMLElement {
  connectedCallback() {
    this.surface = this.querySelector(".flow-surface");
    this.expandedDialog = this.querySelector(".flow-expanded-dialog");
    this.expandToggle = this.querySelector('[data-flow="expand"]');
    this.viewport = this.querySelector(".flow-scroll");
    this.world = this.querySelector(".graph");
    this.virtual = this.dataset.virtualCards ? new Map(JSON.parse(this.dataset.virtualCards).map(card => [card.ref, card])) : null;
    this.virtualInserts = this.virtual ? JSON.parse(this.dataset.virtualInserts) : [];
    this.mountedInserts = new Map();
    this.openCards = new Set();
    if (this.virtual) {
      this.world.dataset.virtual = "";
      this.cardTemplate = document.createElement("template");
    }
    this.canvas = this.querySelector("canvas");
    this.level = 100;
    this.nodes = new Map([...this.world.querySelectorAll("[data-ref]")].map(node => [node.dataset.ref, node]));
    this.ports = new Map([...this.nodes].map(([ref, node]) => [
      ref, new Map([...node.querySelectorAll("[data-flow-port]")].map(port => [port.dataset.flowPort, port])),
    ]));
    this.inputs = new Map([...this.nodes].map(([ref, node]) => [
      ref, new Map([...node.querySelectorAll("[data-flow-input]")].map(input => [input.dataset.flowInput, input])),
    ]));
    this.edges = JSON.parse(this.dataset.edges);
    this.insertions = [...this.querySelectorAll(".flow-insert")];
    this.lifecycle = new AbortController();
    this.positions = null;
    this.applyPositions(JSON.parse(this.dataset.layout || "{}"));
    const { signal } = this.lifecycle;
    this.viewport.addEventListener("scroll", () => this.scheduleDraw(), { signal, passive: true });
    this.viewport.addEventListener("pointerdown", event => this.startPan(event), { signal });
    this.viewport.addEventListener("pointermove", event => this.movePan(event), { signal });
    for (const type of ["pointerup", "pointercancel", "lostpointercapture"]) {
      this.viewport.addEventListener(type, event => this.endPan(event), { signal });
    }
    this.addEventListener("click", event => {
      const control = event.target.closest("[data-flow]");
      if (!control) return;
      switch (control.dataset.flow) {
        case "minus": this.zoom(this.level - 15); break;
        case "plus": this.zoom(this.level + 15); break;
        case "reset": this.zoom(100); this.goToOrigin(); break;
        case "fit": this.fit(); break;
        case "active": this.locateActive(); break;
        case "arrange": this.applyPositions({}); this.saveLayout(); break;
        case "expand": this.setExpanded(!this.expandedDialog.open); break;
      }
    }, { signal });
    this.expandedDialog.addEventListener("cancel", event => {
      event.preventDefault();
      this.setExpanded(false);
    }, { signal });
    this.addEventListener("pointerdown", event => this.startDrag(event), { signal });
    this.addEventListener("pointermove", event => this.updateDrag(event), { signal });
    this.addEventListener("pointerup", event => this.endDrag(event, true), { signal });
    this.addEventListener("pointercancel", event => this.endDrag(event, false), { signal });
    this.addEventListener("lostpointercapture", event => this.endDrag(event, false), { signal });
    this.addEventListener("keydown", event => this.moveWithKey(event), { signal });
    this.world.addEventListener("toggle", event => {
      if (!this.virtual || !event.target.matches("details")) return;
      if (event.target.open) this.openCards.add(event.target.id);
      else this.openCards.delete(event.target.id);
    }, { capture: true, signal });
    this.addEventListener("click", event => {
      const control = event.target.closest("[data-find-flow]");
      if (!control) return;
      const input = this.querySelector("[data-find-ref]");
      if (!this.locateNode(input.value.trim())) input.reportValidity();
    }, { signal });
    this.querySelector("[data-find-ref]")?.addEventListener("keydown", event => {
      if (event.key !== "Enter") return;
      event.preventDefault();
      this.querySelector("[data-find-flow]").click();
    }, { signal });
    this.resize = new ResizeObserver(() => {
      if (this.positions && !this.virtual) this.sizeWorld();
      this.scheduleDraw();
    });
    this.resize.observe(this.viewport);
    for (const node of this.nodes.values()) this.resize.observe(node);
    this.goToOrigin();
    this.scheduleDraw();
  }

  disconnectedCallback() {
    this.lifecycle?.abort();
    this.resize?.disconnect();
    cancelAnimationFrame(this.drawRequest);
    cancelAnimationFrame(this.dragFrame);
    this.drag = null;
    this.pan = null;
    delete this.dataset.panning;
  }

  zoom(level) {
    this.level = Math.max(55, Math.min(145, level));
    this.world.style.setProperty("--flow-zoom", this.level / 100);
    this.querySelector("[data-flow=reset]").textContent = this.level + "%";
    this.querySelector("[data-flow=minus]").disabled = this.level === 55;
    this.querySelector("[data-flow=plus]").disabled = this.level === 145;
    this.scheduleDraw();
  }

  fit() {
    const rect = this.world.getBoundingClientRect();
    const available = Math.min(this.viewport.clientWidth / rect.width, this.viewport.clientHeight / rect.height);
    this.zoom(Math.min(100, Math.floor(this.level * available)));
    this.goToOrigin();
  }

  goToOrigin() {
    const viewport = this.viewport.getBoundingClientRect();
    const world = this.world.getBoundingClientRect();
    this.viewport.scrollBy(world.left - viewport.left, world.top - viewport.top);
  }

  startPan(event) {
    if (!event.isPrimary || event.button !== 0 || event.pointerType === "touch" || this.drag ||
        event.target.closest("[data-ref]")) return;
    const viewport = this.viewport.getBoundingClientRect();
    if (event.clientX >= viewport.left + this.viewport.clientWidth ||
        event.clientY >= viewport.top + this.viewport.clientHeight) return;
    this.pan = { pointer: event.pointerId, x: event.clientX, y: event.clientY,
      left: this.viewport.scrollLeft, top: this.viewport.scrollTop };
    this.viewport.setPointerCapture(event.pointerId);
    this.dataset.panning = "";
    event.preventDefault();
  }

  movePan(event) {
    const pan = this.pan;
    if (pan?.pointer !== event.pointerId) return;
    this.viewport.scrollTo(pan.left + pan.x - event.clientX, pan.top + pan.y - event.clientY);
  }

  endPan(event) {
    if (this.pan?.pointer !== event.pointerId) return;
    this.pan = null;
    delete this.dataset.panning;
  }

  automaticPositions() {
    const world = this.world.getBoundingClientRect();
    const scale = this.level / 100;
    return new Map([...this.nodes].map(([ref, node]) => {
      const rect = node.getBoundingClientRect();
      return [ref, { x: Math.round((rect.left - world.left) / scale), y: Math.round((rect.top - world.top) / scale),
        width: Math.ceil(rect.width / scale), height: Math.ceil(rect.height / scale) }];
    }));
  }

  applyPositions(layout) {
    const arrange = this.querySelector('[data-flow="arrange"]');
    if (this.virtual) {
      this.positions = new Map(Object.entries(layout).filter(([ref]) => this.virtual.has(ref)));
      this.world.toggleAttribute("data-manual", this.positions.size !== 0);
      if (arrange) arrange.disabled = !this.positions.size;
      this.sizeWorld();
      this.scheduleDraw();
      return;
    }
    const saved = Object.entries(layout).filter(([ref]) => this.nodes.has(ref));
    this.positions = null;
    delete this.world.dataset.manual;
    this.world.style.removeProperty("width");
    this.world.style.removeProperty("height");
    if (arrange) arrange.disabled = !saved.length;
    if (!saved.length) {
      this.scheduleDraw();
      return;
    }
    const auto = this.automaticPositions();
    const positions = new Map(saved);
    const occupied = saved.map(([ref, point]) => ({ ...auto.get(ref), ...point })).sort((a, b) => a.y - b.y);
    for (const [ref, point] of auto) {
      if (positions.has(ref)) continue;
      let y = point.y;
      for (const rect of occupied) {
        const overlapX = point.x < rect.x + rect.width + 10 && point.x + point.width + 10 > rect.x;
        if (overlapX && y < rect.y + rect.height + 10 && y + point.height + 10 > rect.y) y = rect.y + rect.height + 12;
      }
      const placed = { x: point.x, y: Math.min(y, 100000) };
      positions.set(ref, placed);
      occupied.push({ ...point, ...placed });
      occupied.sort((a, b) => a.y - b.y);
    }
    this.positions = positions;
    this.world.dataset.manual = "";
    for (const [ref, point] of positions) this.setNodePosition(ref, point);
    this.sizeWorld();
    this.scheduleDraw();
  }

  setNodePosition(ref, point) {
    const node = this.nodes.get(ref);
    node.style.setProperty("--node-x", point.x + "px");
    node.style.setProperty("--node-y", point.y + "px");
    this.positions.set(ref, point);
    if (this.virtual) {
      this.world.dataset.manual = "";
      this.querySelector('[data-flow="arrange"]').disabled = false;
    }
  }

  sizeWorld() {
    let width = 0, height = 0;
    if (this.virtual) {
      for (const [ref, card] of this.virtual) {
        const point = this.positions.get(ref) || card;
        width = Math.max(width, point.x + virtualCardWidth + 47);
        height = Math.max(height, point.y + card.height + 55);
      }
    } else {
      for (const [ref, point] of this.positions) {
        const node = this.nodes.get(ref);
        width = Math.max(width, point.x + node.offsetWidth + 47);
        height = Math.max(height, point.y + node.offsetHeight + 55);
      }
    }
    if (this.world.style.width !== width + "px") this.world.style.width = width + "px";
    if (this.world.style.height !== height + "px") this.world.style.height = height + "px";
  }

  ensureManual() {
    if (this.positions) return;
    this.applyPositions(Object.fromEntries([...this.automaticPositions()].map(([ref, { x, y }]) => [ref, { x, y }])));
  }

  saveLayout(ref) {
    const positions = Object.fromEntries(this.positions || []);
    this.dispatchEvent(new CustomEvent("flow-layout-change", { bubbles: true, detail: positions }));
    const live = this.querySelector("[data-layout-status]");
    if (!live) return;
    const point = positions[ref];
    live.textContent = point ? ref + " · posição " + point.x + ", " + point.y : "Organização automática aplicada.";
  }

  startDrag(event) {
    const handle = event.target.closest("[data-move-node]");
    if (!handle || event.button !== 0 || this.drag) return;
    const ref = handle.dataset.moveNode;
    const node = this.nodes.get(ref);
    const rect = node.getBoundingClientRect();
    const original = Object.fromEntries(this.positions || []);
    this.drag = { ref, original, pointer: event.pointerId, x: event.clientX, y: event.clientY,
      lastX: event.clientX, lastY: event.clientY, offsetX: event.clientX - rect.left, offsetY: event.clientY - rect.top };
    handle.focus({ preventScroll: true });
    handle.setPointerCapture(event.pointerId);
  }

  updateDrag(event) {
    const drag = this.drag;
    if (drag?.pointer !== event.pointerId) return;
    drag.lastX = event.clientX;
    drag.lastY = event.clientY;
    if (!drag.moved) {
      if (Math.hypot(drag.lastX - drag.x, drag.lastY - drag.y) < 4) return;
      drag.moved = true;
      this.ensureManual();
      this.dataset.dragging = "";
      this.nodes.get(drag.ref).dataset.dragging = "";
      this.dragFrame = requestAnimationFrame(() => this.followDrag());
    }
  }

  followDrag() {
    const drag = this.drag;
    if (!drag?.moved) return;
    const viewport = this.viewport.getBoundingClientRect();
    const edge = (value, start, end) => value < start + 24 ? -12 : value > end - 24 ? 12 : 0;
    this.viewport.scrollLeft += edge(drag.lastX, viewport.left, viewport.right);
    this.viewport.scrollTop += edge(drag.lastY, viewport.top, viewport.bottom);
    const world = this.world.getBoundingClientRect();
    const scale = this.level / 100;
    const x = clampPosition((drag.lastX - world.left - drag.offsetX) / scale);
    const y = clampPosition((drag.lastY - world.top - drag.offsetY) / scale);
    const current = this.positions.get(drag.ref) || this.virtual?.get(drag.ref);
    if (x !== current.x || y !== current.y) {
      this.setNodePosition(drag.ref, { x, y });
      this.sizeWorld();
      this.scheduleDraw();
    }
    this.dragFrame = requestAnimationFrame(() => this.followDrag());
  }

  endDrag(event, save) {
    const drag = this.drag;
    if (drag?.pointer !== event.pointerId) return;
    if (save && drag.moved) {
      drag.lastX = event.clientX;
      drag.lastY = event.clientY;
      cancelAnimationFrame(this.dragFrame);
      this.followDrag();
    }
    cancelAnimationFrame(this.dragFrame);
    this.drag = null;
    delete this.dataset.dragging;
    delete this.nodes.get(drag.ref).dataset.dragging;
    if (!drag.moved) return;
    if (save) this.saveLayout(drag.ref);
    else this.applyPositions(drag.original);
  }

  moveWithKey(event) {
    const handle = event.target.closest("[data-move-node]");
    const direction = directions[event.key];
    if (!handle || !direction || this.drag) return;
    event.preventDefault();
    const ref = handle.dataset.moveNode;
    this.ensureManual();
    const { x, y } = this.positions.get(ref) || this.virtual?.get(ref);
    const distance = event.shiftKey ? 40 : 8;
    this.setNodePosition(ref, { x: clampPosition(x + distance * direction[0]), y: clampPosition(y + distance * direction[1]) });
    this.sizeWorld();
    handle.scrollIntoView({ block: "nearest", inline: "nearest" });
    this.scheduleDraw();
    this.saveLayout(ref);
  }

  locateActive() {
    if (this.virtual) {
      const active = [...this.virtual.values()].find(card => activeStatus(card.status));
      if (active) this.locateNode(active.ref);
      return;
    }
    const node = this.world.querySelector('[data-status="RUNNING"], [data-status="WAITING"], [data-status="QUEUED"]');
    if (!node) return;
    const viewport = this.viewport.getBoundingClientRect();
    const rect = node.getBoundingClientRect();
    this.viewport.scrollTo({
      left: this.viewport.scrollLeft + rect.left - viewport.left - (viewport.width - rect.width) / 2,
      top: this.viewport.scrollTop + rect.top - viewport.top - (viewport.height - rect.height) / 2,
    });
    node.querySelector(".flow-node-main").focus({ preventScroll: true });
  }

  locateNode(query) {
    const input = this.querySelector("[data-find-ref]");
    input?.setCustomValidity("");
    const ref = this.virtual?.has(query) ? query :
      (query && [...(this.virtual?.keys() || [])].find(id => id.toLowerCase().includes(query.toLowerCase())));
    const card = this.virtual?.get(ref);
    if (!card) {
      input?.setCustomValidity("Etapa não encontrada.");
      return false;
    }
    const point = this.positions.get(ref) || card;
    const viewport = this.viewport.getBoundingClientRect();
    const world = this.world.getBoundingClientRect();
    const alpha = this.level / 100;
    this.viewport.scrollBy(world.left - viewport.left + (point.x + virtualCardWidth / 2) * alpha - viewport.width / 2,
      world.top - viewport.top + (point.y + card.height / 2) * alpha - viewport.height / 2);
    this.draw();
    this.nodes.get(ref)?.querySelector(".flow-node-main").focus({ preventScroll: true });
    return true;
  }

  selectNode(ref) {
    const previous = this.nodes.get(this.selectedRef);
    previous?.removeAttribute("data-selected");
    previous?.querySelector("[data-inspect-node]")?.setAttribute("aria-expanded", "false");
    this.selectedRef = ref;
    const next = this.nodes.get(ref);
    next?.setAttribute("data-selected", "true");
    next?.querySelector("[data-inspect-node]")?.setAttribute("aria-expanded", "true");
  }

  updateVirtualCards(changed) {
    for (const update of changed) {
      Object.assign(this.virtual.get(update.ref), update);
      const node = this.nodes.get(update.ref);
      if (!node) continue;
      const wasFocused = node.contains(document.activeElement);
      node.remove();
      this.nodes.delete(update.ref);
      this.ports.delete(update.ref);
      this.inputs.delete(update.ref);
      if (wasFocused) this.focusVirtualRef = update.ref;
    }
    if (changed.length) this.scheduleDraw();
  }

  syncVisibleNodes(box) {
    const origin = this.world.getBoundingClientRect();
    const scale = this.level / 100;
    const x0 = (box.left - origin.left) / scale;
    const y0 = (box.top - origin.top) / scale;
    const x1 = x0 + this.viewport.clientWidth / scale;
    const y1 = y0 + this.viewport.clientHeight / scale;
    const fragment = document.createDocumentFragment();
    for (const [ref, card] of this.virtual) {
      const point = this.positions.get(ref) || card;
      let node = this.nodes.get(ref);
      const visible = point.x < x1 && point.x + virtualCardWidth > x0 && point.y < y1 && point.y + card.height > y0;
      if (!visible && ref !== this.drag?.ref) {
        if (node) {
          node.remove();
          this.nodes.delete(ref);
          this.ports.delete(ref);
          this.inputs.delete(ref);
        }
        continue;
      }
      if (!node) {
        this.cardTemplate.innerHTML = card.html;
        node = this.cardTemplate.content.firstElementChild;
        if (node.querySelector("[data-inspect-node]")) {
          node.toggleAttribute("data-selected", ref === this.selectedRef);
          node.querySelector("[data-inspect-node]").setAttribute("aria-expanded", String(ref === this.selectedRef));
        }
        for (const detail of node.querySelectorAll("details")) detail.open = this.openCards.has(detail.id);
        node.style.width = virtualCardWidth + "px";
        node.style.height = card.height + "px";
        fragment.append(node);
        this.nodes.set(ref, node);
        this.ports.set(ref, new Map([...node.querySelectorAll("[data-flow-port]")].map(port => [port.dataset.flowPort, port])));
        this.inputs.set(ref, new Map([...node.querySelectorAll("[data-flow-input]")].map(input => [input.dataset.flowInput, input])));
      }
      const x = point.x + "px", y = point.y + "px";
      if (node.style.getPropertyValue("--node-x") !== x) node.style.setProperty("--node-x", x);
      if (node.style.getPropertyValue("--node-y") !== y) node.style.setProperty("--node-y", y);
    }
    this.world.append(fragment);
    if (this.focusVirtualRef) {
      this.nodes.get(this.focusVirtualRef)?.querySelector(".flow-node-main").focus({ preventScroll: true });
      this.focusVirtualRef = null;
    }
    const layer = this.querySelector(".flow-insert-layer");
    if (layer) {
      for (const descriptor of this.virtualInserts) {
        const existing = this.mountedInserts.get(descriptor);
        if (this.nodes.has(descriptor.from) || this.nodes.has(descriptor.to)) {
          if (existing) continue;
          this.cardTemplate.innerHTML = descriptor.html;
          const button = this.cardTemplate.content.firstElementChild;
          layer.append(button);
          this.mountedInserts.set(descriptor, button);
        } else if (existing) {
          existing.remove();
          this.mountedInserts.delete(descriptor);
        }
      }
      this.insertions = [...this.mountedInserts.values()];
    }
    return { x0, y0, x1, y1, origin, scale };
  }

  position() {
    return { zoom: this.level, left: this.viewport.scrollLeft, top: this.viewport.scrollTop, expanded: this.expandedDialog.open };
  }

  setExpanded(expanded) {
    if (expanded === this.expandedDialog.open) return;
    const { left, top } = this.position();
    if (expanded) {
      this.expandedDialog.append(this.surface);
      this.expandedDialog.showModal();
    } else {
      this.expandedDialog.close();
      this.insertBefore(this.surface, this.expandedDialog);
    }
    this.expandToggle.textContent = expanded ? "Fechar modo expandido" : "Expandir diagrama";
    this.expandToggle.setAttribute("aria-pressed", String(expanded));
    this.expandToggle.focus({ preventScroll: true });
    this.viewport.scrollTo(left, top);
    this.scheduleDraw();
  }

  restore(position) {
    if (!position) return;
    this.setExpanded(position.expanded);
    this.zoom(position.zoom);
    this.viewport.scrollTo(position.left, position.top);
  }

  scheduleDraw() {
    cancelAnimationFrame(this.drawRequest);
    this.drawRequest = requestAnimationFrame(() => this.draw());
  }

  draw() {
    const box = this.viewport.getBoundingClientRect();
    const width = this.viewport.clientWidth;
    const height = this.viewport.clientHeight;
    if (!width || !height) return;
    const area = this.virtual ? this.syncVisibleNodes(box) : null;
    const ratio = Math.min(window.devicePixelRatio || 1, 2);
    const canvas = this.canvas;
    canvas.width = Math.round(width * ratio);
    canvas.height = Math.round(height * ratio);
    canvas.style.width = width + "px";
    canvas.style.height = height + "px";
    const ctx = canvas.getContext("2d");
    if (!ctx) return;
    ctx.scale(ratio, ratio);
    ctx.lineWidth = 1.7;
    const boxes = new Map([...this.nodes].map(([ref, node]) => [ref, node.getBoundingClientRect()]));
    const heads = new Map([...this.nodes].map(([ref, node]) =>
      [ref, node.querySelector(".flow-node-main").getBoundingClientRect()]));
    const terminals = new Map([...this.ports].map(([ref, ports]) => [
      ref, new Map([...ports].map(([index, port]) =>
        [index, port.querySelector(".flow-port-terminal").getBoundingClientRect()])),
    ]));
    const entrances = new Map([...this.inputs].map(([ref, inputs]) => [
      ref, new Map([...inputs].map(([key, input]) =>
        [key, input.querySelector(".flow-input-terminal").getBoundingClientRect()])),
    ]));
    const rectOf = ref => {
      const mounted = boxes.get(ref);
      if (mounted || !area) return mounted;
      const card = this.virtual.get(ref);
      if (!card) return undefined;
      const point = this.positions.get(ref) || card;
      const left = area.origin.left + point.x * area.scale, top = area.origin.top + point.y * area.scale;
      return { left, top, right: left + virtualCardWidth * area.scale, bottom: top + card.height * area.scale };
    };
    const edgeGeometry = (from, to, port, join) => {
      const source = rectOf(from), target = rectOf(to);
      const x = source.right - box.left, tx = target.left - box.left;
      const center = rect => (rect.top + rect.bottom) / 2 - box.top;
      const sourceAnchor = terminals.get(from)?.get(String(port)) || heads.get(from);
      const targetAnchor = entrances.get(to)?.get(join + ":" + from) || heads.get(to);
      const y = sourceAnchor ? center(sourceAnchor) : source.top + 54 * area.scale - box.top;
      const ty = targetAnchor ? center(targetAnchor) : target.top + 54 * area.scale - box.top;
      const rail = Math.max(source.bottom, target.bottom) - box.top + 21;
      const route = tx - x < 30 ? [[x, y], [x + 20, y], [x + 20, rail], [tx - 20, rail], [tx - 20, ty], [tx - 6, ty]] : null;
      return { x, y, tx, ty, route, turn: Math.max(16, (tx - x) * .43) };
    };
    for (const { from, to, join, port } of this.edges) {
      if (area) {
        const source = this.positions.get(from) || this.virtual.get(from);
        const target = this.positions.get(to) || this.virtual.get(to);
        if (Math.min(source.x, target.x) - 32 > area.x1 || Math.max(source.x, target.x) + virtualCardWidth + 32 < area.x0 ||
            Math.min(source.y, target.y) > area.y1 ||
            Math.max(source.y + this.virtual.get(from).height, target.y + this.virtual.get(to).height) + 40 < area.y0) continue;
      }
      const source = rectOf(from);
      const target = rectOf(to);
      if (!source || !target || Math.max(source.right, target.right) < box.left ||
          Math.min(source.left, target.left) > box.right) continue;
      const { x, y, tx, ty, turn, route } = edgeGeometry(from, to, port, join);
      const selected = this.virtual?.get(from)?.branch;
      const branch = this.ports.get(from)?.get(String(port))?.dataset.branchState ||
        (Number.isInteger(selected) && Number.isInteger(port) ? selected === port ? "selected" : "unselected" : "");
      const active = this.nodes.get(to)?.dataset.status || this.virtual?.get(to)?.status;
      const highlighted = branch === "selected" || activeStatus(active);
      ctx.strokeStyle = ctx.fillStyle = highlighted ? "#237855" : branch === "unselected" ? "#9da8a2" :
        port !== undefined && port !== "continue" ? "#7354a0" : "#789488";
      ctx.lineWidth = highlighted ? 2.6 : 1.7;
      ctx.setLineDash(join === "any" ? [4, 4] : []);
      ctx.beginPath();
      ctx.moveTo(x, y);
      if (route) for (const point of route.slice(1)) ctx.lineTo(...point);
      else ctx.bezierCurveTo(x + turn, y, tx - turn, ty, tx - 6, ty);
      ctx.stroke();
      ctx.beginPath();
      ctx.moveTo(tx - 2, ty);
      ctx.lineTo(tx - 8, ty - 3.5);
      ctx.lineTo(tx - 8, ty + 3.5);
      ctx.closePath();
      ctx.fill();
    }
    this.placeInsertions(box, boxes, heads, edgeGeometry, width, height, rectOf);
  }

  placeInsertions(viewport, boxes, heads, edgeGeometry, width, height, rectOf) {
    const occupied = [];
    const center = rect => (rect.top + rect.bottom) / 2 - viewport.top;
    const visible = ([x, y]) => x >= 14 && x <= width - 14 && y >= 14 && y <= height - 14;
    const clear = ([x, y]) => occupied.every(([px, py]) => Math.hypot(px - x, py - y) >= 30) &&
      [...boxes.values()].every(rect => x + 12 < rect.left - viewport.left || x - 12 > rect.right - viewport.left ||
        y + 12 < rect.top - viewport.top || y - 12 > rect.bottom - viewport.top);
    for (const button of this.insertions) {
      const source = rectOf(button.dataset.insertFrom);
      const target = rectOf(button.dataset.insertTo);
      const points = [];
      if (source && target) {
        const { x, y, tx, ty, turn, route } = edgeGeometry(button.dataset.insertFrom, button.dataset.insertTo, button.dataset.insertPort,
          button.dataset.insertJoin);
        for (const t of [.5, .35, .65, .23, .77, .15, .85]) {
          if (route) {
            points.push(pointOnLine(route, t));
            continue;
          }
          const inverse = 1 - t;
          points.push([inverse ** 3 * x + 3 * inverse ** 2 * t * (x + turn) +
            3 * inverse * t ** 2 * (tx - turn) + t ** 3 * (tx - 6),
          y + (3 * inverse * t ** 2 + t ** 3) * (ty - y)]);
        }
      } else if (source) points.push([source.right - viewport.left + 17, center(source)]);
      else if (target) {
        const head = heads.get(button.dataset.insertTo);
        points.push([target.left - viewport.left - 17, center(head)]);
      }
      const point = points.find(point => visible(point) && clear(point)) || points.find(visible);
      button.hidden = !point;
      if (!point) continue;
      occupied.push(point);
      button.style.left = point[0] + "px";
      button.style.top = point[1] + "px";
    }
  }
}

customElements.define("batuta-flow", BatutaFlow);
