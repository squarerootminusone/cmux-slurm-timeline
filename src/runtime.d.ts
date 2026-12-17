/* The subset of cmux's reactive JS sidebar runtime this panel uses
   (https://github.com/manaflow-ai/cmux/blob/main/docs/custom-sidebars.md). Props that take
   a function become live bindings. */

type Bind<T> = T | (() => T);

interface View {
  font(size: Bind<number | string>): View;
  weight(w: Bind<string>): View;
  monospaced(): View;
  color(c: Bind<string>): View;
  lineLimit(n: number): View;
  truncation(mode: string): View;
  padding(n: number): View;
  paddingHorizontal(n: number): View;
  paddingVertical(n: number): View;
  paddingTop(n: Bind<number>): View;
  paddingLeading(n: Bind<number>): View;
  paddingTrailing(n: Bind<number>): View;
  paddingBottom(n: Bind<number>): View;
  marginLeading(n: Bind<number>): View;
  background(c: Bind<string>): View;
  hoverBackground(c: string): View;
  /** Shown only while the nearest ancestor with hoverBackground is hovered (opacity, so layout holds). */
  showOnHover(): View;
  cornerRadius(n: number): View;
  borderColor(c: Bind<string>): View;
  opacity(n: Bind<number>): View;
  frame(f: Bind<Record<string, number | string>>): View;
  fixedSize(axis?: string): View;
  layoutPriority(n: number): View;
  fill(c: Bind<string>): View;
  stroke(c: Bind<string>): View;
  strokeWidth(n: Bind<number>): View;
  /** Accepted, but cmux (0.65) draws no tooltip for it. */
  help(text: Bind<string>): View;
  cursor(kind: string): View;
  onTap(fn: () => void): View;
  contextMenu(items: View[]): View;
}

interface StackProps {
  spacing?: number;
  alignment?: string;
}

declare function sidebar(fn: () => View, opts?: { surface?: string }): void;
declare function VStack(props: StackProps, children: View[]): View;
declare function VStack(children: View[]): View;
declare function HStack(props: StackProps, children: View[]): View;
declare function HStack(children: View[]): View;
declare function ZStack(props: StackProps, children: View[]): View;
declare function Text(text: Bind<string>): View;
declare function Rectangle(props?: Record<string, number>): View;
declare function RoundedRectangle(props?: Record<string, number>): View;
declare function Spacer(props?: { minLength?: number }): View;
declare function Divider(): View;
declare function Button(label: Bind<string>, fn: () => void): View;
declare function ForEach<T>(opts: { items: () => T[]; key: (item: T) => string }, row: (item: () => T) => View): View;
declare function signal<T>(initial: T): [() => T, (v: T) => void];
declare function computed<T>(fn: () => T): () => T;
declare function cmux(method: string, params: Record<string, unknown>): void;
declare function openURL(url: string): void;
declare const clipboard: { write(text: string): boolean };
interface LiveWorkspace {
  id: string;
  title?: string;
  index?: number;
  agents?: { kind?: string; surfaceId?: string; status?: string }[];
}
declare const data: {
  clock(): { epoch: number; time: string } | undefined;
  workspaces(): LiveWorkspace[] | undefined;
};

/** What a `Canvas` draws: `items` in order (a rectangle, and one line of text when `text` is set,
    cut to fit with an ellipsis) and `targets`, the parts that take hover cards (`tip`), clicks and
    right-click menus; the last target under the pointer wins. Coordinates are the canvas's own. */
interface CanvasItem {
  x: number; y: number; w: number; h: number;
  r?: number; fill?: string; stroke?: string; lineWidth?: number;
  text?: string; size?: number; weight?: string; color?: string; mono?: boolean; align?: string;
}
interface CanvasTipLine { text: string; size?: number; weight?: string; color?: string; lines?: number; top?: number }
interface CanvasTarget {
  key: string; x: number; y: number; w: number; h: number;
  /** What VoiceOver reads; else the card's first line. */
  label?: string; cursor?: string; tip?: CanvasTipLine[]; menu?: { action: string; title: string }[];
}
interface CanvasContent { items: CanvasItem[]; targets: CanvasTarget[]; tipFill?: string; tipBorder?: string }
/** One view drawing any number of shapes (cmux with the sidebar Canvas; undefined in older cmux, so
    check `typeof Canvas`). `onTap` gets the target's key, and `action` for a menu choice. */
declare const Canvas: (opts: { content: Bind<CanvasContent>; onTap?: (e: { key: string; action?: string }) => void }) => View;
