import asyncio
import json
import os
import tkinter as tk
import tkinter.scrolledtext as st
import websockets

# Config precedence: env WS_URL > config.json > default
WS_URL = os.getenv("WS_URL")
if not WS_URL and os.path.exists("config.json"):
    try:
        with open("config.json", "r", encoding="utf-8") as f:
            WS_URL = json.load(f).get("WS_URL")
    except Exception:
        WS_URL = None
WS_URL = WS_URL or "ws://localhost:8000/ws"


class ChatClient:
    def __init__(self, root: tk.Tk):
        self.root = root
        self.root.title("Chat Client")
        self.root.columnconfigure(0, weight=1)

        # Nickname controls (visible field)
        initial_nick = os.environ.get("NICK") or "Guest"
        self.nick_var = tk.StringVar(value=initial_nick)
        self.nick = self.nick_var.get()
        nick_frame = tk.Frame(self.root)
        nick_frame.grid(row=0, column=0, columnspan=2, sticky="ew", padx=8, pady=(8, 0))
        tk.Label(nick_frame, text="Nick:").grid(row=0, column=0, padx=(0, 6))
        self.nick_entry = tk.Entry(nick_frame, textvariable=self.nick_var, width=20)
        self.nick_entry.grid(row=0, column=1, padx=(0, 6))
        tk.Button(nick_frame, text="Set", command=self.apply_nick).grid(row=0, column=2)

        # Messages area
        self.messages = st.ScrolledText(self.root, state="disabled", width=60, height=20)
        self.messages.grid(row=1, column=0, columnspan=2, padx=8, pady=8)

        # Input area
        self.entry = tk.Entry(self.root, width=50)
        self.entry.grid(row=2, column=0, padx=8, pady=(0, 8), sticky="ew")
        self.send_btn = tk.Button(self.root, text="Send", command=self.on_send)
        self.send_btn.grid(row=2, column=1, padx=8, pady=(0, 8))

        self.update_title()
        self.ws = None
        self.loop = asyncio.get_event_loop()
        self.root.protocol("WM_DELETE_WINDOW", self.on_close)
        self.loop.create_task(self.run())
        self.poll_loop()

    def poll_loop(self):
        # Integrate asyncio loop with Tkinter
        try:
            self.loop.stop()
            self.loop.run_forever()
        finally:
            self.root.after(50, self.poll_loop)

    def apply_nick(self):
        self.nick = (self.nick_var.get() or "Guest").strip()
        self.nick_var.set(self.nick)
        self.update_title()

    def update_title(self):
        try:
            self.root.title(f"Chat Client - {self.nick}")
        except Exception:
            self.root.title("Chat Client")

    async def run(self):
        while True:
            try:
                async with websockets.connect(WS_URL, ping_interval=20) as ws:
                    self.ws = ws
                    await self.append(f"Connected to {WS_URL}\n")
                    async for msg in ws:
                        try:
                            data = json.loads(msg)
                            nick = data.get("nick") or "anon"
                            text = data.get("cleaned") or data.get("value") or msg
                            out = f"{nick}: {text}"
                        except Exception:
                            out = msg
                        await self.append(out + "\n")
            except Exception as e:
                await self.append(f"Disconnected: {e}. Reconnecting...\n")
                await asyncio.sleep(2)

    async def append(self, text: str):
        self.messages.configure(state="normal")
        self.messages.insert(tk.END, text)
        self.messages.configure(state="disabled")
        self.messages.see(tk.END)

    def on_send(self):
        msg = self.entry.get().strip()
        if not msg:
            return
        self.entry.delete(0, tk.END)
        self.loop.create_task(self._send(msg))

    async def _send(self, msg: str):
        if self.ws is None:
            await self.append("Not connected yet...\n")
            return
        try:
            payload = json.dumps({"nick": self.nick, "text": msg})
            await self.ws.send(payload)
        except Exception as e:
            await self.append(f"Send failed: {e}\n")

    def on_close(self):
        self.root.destroy()
        os._exit(0)

if __name__ == "__main__":
    root = tk.Tk()
    ChatClient(root)
    root.mainloop()
