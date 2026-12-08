import { NextRequest, NextResponse } from 'next/server';
import { runtime } from '@/lib/runtime';

// Set which calls run without a person: manual, accept_edits or auto. The
// next tool call follows it, in a run that is going too.
export async function POST(req: NextRequest) {
  const { threadId, mode } = await req.json();
  try {
    await runtime.hitl.setMode({ threadId, mode });
    return NextResponse.json({ accepted: true, mode });
  } catch (err) {
    return NextResponse.json({ accepted: false, error: err instanceof Error ? err.message : String(err) }, { status: 409 });
  }
}
