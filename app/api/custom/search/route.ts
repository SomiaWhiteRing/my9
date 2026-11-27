import { buildCustomSearchResponse } from "@/lib/custom/types";
import { itunesErrorResponseInit } from "@/lib/itunes/search";
import {
  parseCustomSearchSource,
  searchCustomSource,
} from "@/lib/custom/search";
import { normalizeSearchQuery, parseSearchOffset } from "@/lib/search/query";

export async function GET(request: Request) {
  const { searchParams } = new URL(request.url);
  const source = parseCustomSearchSource(searchParams.get("source"));
  const query = normalizeSearchQuery(searchParams.get("q"));

  if (!source) {
    return Response.json(
      {
        ok: false,
        error: "source 参数无效",
        code: "invalid_source",
      },
      { status: 400 }
    );
  }

  if (!query) {
    return Response.json(buildCustomSearchResponse({ source, query: "", items: [] }));
  }

  try {
    const page = await searchCustomSource({ source, query, offset: parseSearchOffset(searchParams.get("offset")) });
    return Response.json(buildCustomSearchResponse({ source, query, ...page }));
  } catch (error) {
    return Response.json(
      {
        ...buildCustomSearchResponse({ source, query, items: [] }),
        ok: false,
        error: error instanceof Error ? error.message : "搜索失败",
      },
      source === "apple" ? itunesErrorResponseInit(error) : { status: 500 }
    );
  }
}
