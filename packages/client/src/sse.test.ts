import { describe, expect, it } from "vitest";

import { StreamProtocolError } from "./errors.js";
import { IncrementalSSEParser } from "./sse.js";

describe("IncrementalSSEParser", () => {
  it("decodes arbitrary UTF-8 splits, mixed line endings, comments, and multiline data", () => {
    const wire = new TextEncoder().encode(
      "\uFEFF: heartbeat\r\nevent: update\rid: 42\nretry: 1500\r\n" +
      "data: snow ☃\r\ndata: second\r\n\r\n",
    );
    const parser = new IncrementalSSEParser();
    const events = [];
    for (const byte of wire) events.push(...parser.push(Uint8Array.of(byte)));
    events.push(...parser.finish());

    expect(events).toEqual([{
      data: "snow ☃\nsecond",
      event: "update",
      id: "42",
      retry: 1500,
    }]);
  });

  it("dispatches on a bare CR even if the connection stays open", () => {
    const parser = new IncrementalSSEParser();
    const encoder = new TextEncoder();
    expect(parser.push(encoder.encode("data: first\r\r"))).toEqual([
      { event: "message", data: "first" },
    ]);
    // A split CRLF is a single delimiter, even with empty reads in between.
    expect(parser.push(encoder.encode("\ndata: second\r"))).toEqual([]);
    expect(parser.push(new Uint8Array())).toEqual([]);
    expect(parser.push(encoder.encode("\ndata: third\r\n\r"))).toEqual([
      { event: "message", data: "second\nthird" },
    ]);
    expect(parser.push(encoder.encode("\n"))).toEqual([]);
    expect(parser.finish()).toEqual([]);
  });

  it("strips exactly one leading UTF-8 BOM regardless of chunk boundaries", () => {
    const wire = new TextEncoder().encode("\uFEFF\uFEFFdata: ignored\ndata: kept\n\n");
    for (let split = 0; split <= wire.length; split += 1) {
      const parser = new IncrementalSSEParser();
      expect([
        ...parser.push(wire.subarray(0, split)),
        ...parser.push(wire.subarray(split)),
        ...parser.finish(),
      ]).toEqual([{ event: "message", data: "kept" }]);
    }
  });

  it("discards a frame not terminated by a blank line at EOF", () => {
    const parser = new IncrementalSSEParser();
    expect(parser.push(new TextEncoder().encode("id: 2\ndata: {\"partial\":true}\n"))).toEqual([]);
    expect(parser.finish()).toEqual([]);
  });

  it("dispatches the same frame when the final blank line is present", () => {
    const parser = new IncrementalSSEParser();
    expect(parser.push(new TextEncoder().encode("id: 2\ndata: ok\n\n"))).toEqual([{
      data: "ok",
      event: "message",
      id: "2",
    }]);
    expect(parser.finish()).toEqual([]);
  });

  it("ignores NUL ids and invalid retry fields", () => {
    const parser = new IncrementalSSEParser();
    expect(parser.push(new TextEncoder().encode("id: bad\0id\nretry: +2\ndata:\n\n"))).toEqual([{
      data: "",
      event: "message",
    }]);
  });

  it("rejects invalid UTF-8 and bounds non-delimiter event bytes", () => {
    expect(() => new IncrementalSSEParser().push(Uint8Array.of(0xff))).toThrow(StreamProtocolError);

    const exact = new IncrementalSSEParser(7);
    expect(exact.push(new TextEncoder().encode("data: x\n\n"))).toHaveLength(1);
    const tooSmall = new IncrementalSSEParser(6);
    expect(() => tooSmall.push(new TextEncoder().encode("data: x\n\n"))).toThrow(/exceeds 6 bytes/);

    const split = new IncrementalSSEParser(9);
    expect(split.push(new TextEncoder().encode("data: "))).toEqual([]);
    expect(split.push(new TextEncoder().encode("☃"))).toEqual([]);
    expect(() => split.push(Uint8Array.of(0x78))).toThrow(/exceeds 9 bytes/);
  });
});
