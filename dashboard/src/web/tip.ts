// One tooltip for every HTML mark: hover or keyboard focus. Text only, never HTML.
let box: HTMLElement | null = null;

function show(text: string, x: number, y: number) {
  box ??= document.body.appendChild(Object.assign(document.createElement("div"), { id: "tip", role: "tooltip" }));
  box.textContent = text;
  const { width, height } = box.getBoundingClientRect();
  box.style.left = `${Math.max(8, Math.min(x + 12, innerWidth - width - 8))}px`;
  box.style.top = `${y + height + 24 > innerHeight ? y - height - 12 : y + 16}px`;
}
const hide = () => box && (box.textContent = "");

export const tip = (text: string) => ({
  "aria-label": text,
  onPointerMove: (e: PointerEvent) => show(text, e.clientX, e.clientY),
  onPointerDown: (e: PointerEvent) => show(text, e.clientX, e.clientY),
  onPointerLeave: hide,
  onFocus: (e: FocusEvent) => {
    const r = (e.currentTarget as Element).getBoundingClientRect();
    show(text, r.left, r.bottom - 8);
  },
  onBlur: hide,
});
// A tap elsewhere, a scroll or a page change puts the tooltip away.
addEventListener("hashchange", hide);
addEventListener("scroll", hide, { passive: true });
