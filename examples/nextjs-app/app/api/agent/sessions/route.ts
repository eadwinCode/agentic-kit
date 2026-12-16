import { NextRequest, NextResponse } from 'next/server';
import { runtime } from '@/lib/runtime';

/** The sessions started on a thread: agent runs on their own sub-threads,
 *  with the approvals each one waits on. */
export async function GET(req: NextRequest) {
  const threadId = req.nextUrl.searchParams.get('threadId');
  if (!threadId) {
    return NextResponse.json({ error: 'threadId is required' }, { status: 400 });
  }
  return NextResponse.json({ sessions: await runtime.listSessions(threadId) });
}
