import type { ComponentProps } from "react";
import { fireEvent, screen, waitFor } from "@testing-library/react";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import type { Calendar } from "@multica/ui/components/ui/calendar";
import { renderWithI18n } from "../test/i18n";
import { DateOnlyPicker } from "./date-only-picker";

// The production wrapper keeps the date library out of the import graph, so a
// cold suite pays the Calendar module's load inside the per-test budget:
// measured 4.3 s on a quiet runner — over the 5 s deadline once render and
// queries join, and always over it under CI load. This suite pins the picker's
// behaviour, not the lazy loading, which the ui package's own lazy-calendar
// spec covers: render the real Calendar synchronously instead, so calendar
// readiness is deterministic and production keeps its lazy loading.
vi.mock("@multica/ui/components/ui/lazy-calendar", async () => {
  const { Calendar: RealCalendar } = await import("@multica/ui/components/ui/calendar");
  return {
    LazyCalendar: (props: ComponentProps<typeof Calendar>) => (
      <RealCalendar {...props} />
    ),
  };
});

describe("date picker progressive disclosure", () => {
  beforeEach(() => {
    // Thursday, November 5, 2026 local. Only the clock is faked. The calendar
    // shows the current month, so the fixed test dates only render while the
    // run date falls inside November; pinning the clock keeps them there on
    // any run date.
    vi.useFakeTimers({ toFake: ["Date"] });
    vi.setSystemTime(new Date(2026, 10, 5, 12, 0));
  });
  afterEach(() => vi.useRealTimers());

  it("keeps the calendar mounted when its one-shot defaultOpen flag clears", async () => {
    const props = { value: null, onChange: vi.fn(), icon: <span />, placeholder: "Start date", emptyLabel: "No date" };
    const { rerender } = renderWithI18n(<DateOnlyPicker {...props} defaultOpen />);
    expect(await screen.findByRole("grid")).toBeVisible();
    rerender(<DateOnlyPicker {...props} defaultOpen={false} />);
    expect(screen.getByRole("grid")).toBeVisible();
  });

  it("selects a calendar day after loading and closes the picker", async () => {
    const onChange = vi.fn();
    renderWithI18n(<DateOnlyPicker value="2026-11-05" onChange={onChange} icon={<span />} placeholder="Start date" emptyLabel="No date" defaultOpen />);
    await screen.findByRole("grid");
    const target = new Date(2026, 10, 6);
    fireEvent.click(document.querySelector(`button[data-day="${target.toLocaleDateString()}"]`)!);
    expect(onChange).toHaveBeenCalledWith("2026-11-06");
    await waitFor(() => expect(screen.queryByRole("grid")).not.toBeInTheDocument());
  });
});
