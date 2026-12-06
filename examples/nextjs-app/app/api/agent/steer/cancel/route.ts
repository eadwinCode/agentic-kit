import { NextRequest, NextResponse } from 'next/server';
import { chat } from '@/lib/runtime';

// Take back a queued message the run has not taken yet.
export async function POST(req: NextRequest) {
  const { threadId, messageId } = await req.json();
  const result = await chat.cancelSteer({ threadId, messageId });
  return NextResponse.json(result, { status: result.accepted ? 200 : 409 });
}
