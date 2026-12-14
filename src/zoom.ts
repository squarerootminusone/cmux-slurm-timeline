/* Zoom stops, in hours across the panel, PAST of it before now. Shared by the view and the poller:
   ended jobs stay in the panel data as far back as the widest stop shows. */
export const SPANS = [0.5, 1, 2, 3, 6, 12, 24, 48, 96, 168];
export const PAST = 2 / 3;
export const HISTORY_HOURS = SPANS.at(-1)! * PAST;
