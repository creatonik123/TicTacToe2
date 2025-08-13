import asyncio
import json
from aiohttp import web

clients = set()
client_symbols = {}
moves = [""] * 9
current_turn = "X"
game_over = False

winning_combinations = [
    [0, 1, 2],
    [3, 4, 5],
    [6, 7, 8],  # Rows
    [0, 3, 6],
    [1, 4, 7],
    [2, 5, 8],  # Columns
    [0, 4, 8],
    [2, 4, 6]  # Diagonals
]


def assign_symbol():
    symbols_in_use = list(client_symbols.values())
    return "X" if "X" not in symbols_in_use else "O" if "O" not in symbols_in_use else None


def check_win(symbol):
    for combo in winning_combinations:
        if all(moves[i] == symbol for i in combo):
            return True
    return False


def is_draw():
    return all(cell != "" for cell in moves)


async def notify_all():
    board_state = json.dumps({
        "type": "update_board",
        "board": moves,
        "current_turn": current_turn
    })
    await asyncio.gather(*(ws.send_str(board_state) for ws in clients
                           if not ws.closed))


async def websocket_handler(request):
    global current_turn, game_over

    ws = web.WebSocketResponse()
    await ws.prepare(request)

    clients.add(ws)
    symbol = assign_symbol()

    if symbol:
        client_symbols[ws] = symbol
        await ws.send_str(
            json.dumps({
                "type": "assign_symbol",
                "symbol": symbol
            }))
        print(f"Player joined with symbol: {symbol}")
    else:
        await ws.send_str(
            json.dumps({
                "type": "info",
                "message": "Spectator mode. Game full."
            }))
        print("Spectator joined.")

    await notify_all()

    try:
        async for msg in ws:
            if msg.type == web.WSMsgType.TEXT:
                try:
                    index, player_symbol = msg.data.strip().split(",")
                    index = int(index)

                    if ws not in client_symbols:
                        await ws.send_str(
                            json.dumps({
                                "type":
                                "error",
                                "message":
                                "Spectators cannot make moves."
                            }))
                        continue

                    if game_over:
                        await ws.send_str(
                            json.dumps({
                                "type":
                                "error",
                                "message":
                                "Game over. Refresh to start a new game."
                            }))
                        continue

                    if client_symbols[ws] != player_symbol:
                        await ws.send_str(
                            json.dumps({
                                "type":
                                "error",
                                "message":
                                "You can't play as another symbol."
                            }))
                        continue

                    if player_symbol != current_turn:
                        await ws.send_str(
                            json.dumps({
                                "type":
                                "error",
                                "message":
                                f"It's not your turn. Current turn: {current_turn}"
                            }))
                        continue

                    if 0 <= index < 9 and moves[index] == "":
                        moves[index] = player_symbol

                        if check_win(player_symbol):
                            game_over = True
                            await notify_all()
                            win_msg = json.dumps({
                                "type":
                                "info",
                                "message":
                                f"Player {player_symbol} wins!"
                            })
                            await asyncio.gather(*(c.send_str(win_msg)
                                                   for c in clients))
                            continue

                        if is_draw():
                            game_over = True
                            await notify_all()
                            draw_msg = json.dumps({
                                "type": "info",
                                "message": "It's a draw!"
                            })
                            await asyncio.gather(*(c.send_str(draw_msg)
                                                   for c in clients))
                            continue

                        current_turn = "O" if current_turn == "X" else "X"
                        await notify_all()
                    else:
                        await ws.send_str(
                            json.dumps({
                                "type":
                                "error",
                                "message":
                                "Invalid move or cell already taken."
                            }))
                except Exception:
                    await ws.send_str(
                        json.dumps({
                            "type": "error",
                            "message": "Invalid message format."
                        }))
    finally:
        print("Client disconnected.")
        clients.discard(ws)
        old_symbol = client_symbols.pop(ws, None)

        for client in clients:
            if client not in client_symbols:
                new_symbol = assign_symbol()
                if new_symbol:
                    client_symbols[client] = new_symbol
                    await client.send_str(
                        json.dumps({
                            "type": "assign_symbol",
                            "symbol": new_symbol
                        }))
                    print(
                        f"Spectator promoted to player with symbol: {new_symbol}"
                    )
                    break

        await notify_all()

    return ws


# Serve static files
app = web.Application()
app.router.add_get("/", lambda request: web.FileResponse("./index.html"))
app.router.add_get("/ws", websocket_handler)
app.router.add_static("/", "./")

web.run_app(app, host="0.0.0.0", port=8080)
