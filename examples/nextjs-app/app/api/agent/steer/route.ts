import { NextRequest, NextResponse } from 'next/server';
import { chat } from '@/lib/runtime';

// A message sent while a run is going. mode "queue" (the default) waits for
// the end of the current step; "interrupt" cuts the step that runs now. The
// run takes the message itself: no worker is started here.
export async function POST(req: NextRequest) {
  const { threadId, prompt, attachments, mode, clientMessageId } = await req.json();
  const result = await chat.steer({ threadId, prompt, attachments, mode, clientMessageId });
  return NextResponse.json(result, { status: result.accepted ? 202 : 409 });
}
