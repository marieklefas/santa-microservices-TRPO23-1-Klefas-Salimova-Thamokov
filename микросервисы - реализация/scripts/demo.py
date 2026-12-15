"""Демонстрация сценариев из docs/04-main-process.md.

Запуск (система уже поднята через docker compose up -d):
    python scripts/demo.py success      # сценарий 0: успешный заказ, доставка, запрет выхода
    python scripts/demo.py out-of-stock # сбой 1: товар закончился после холда
    python scripts/demo.py crash        # сбой 2: Order Service упал посреди саги
    python scripts/demo.py leave        # сбой 3: участник вышел после жеребьевки
    python scripts/demo.py all          # все по очереди

Нужна библиотека httpx: pip install httpx
"""
import sys
import time
import uuid

import httpx

GATEWAY = "http://localhost:8080"
MARKETPLACE = "http://localhost:8091"
PROVIDER = "http://localhost:8092"
ORDER_SERVICE = "http://localhost:8083"  # только для включения имитации падения

sys.stdout.reconfigure(encoding="utf-8")
client = httpx.Client(timeout=10)


class User:
    def __init__(self, name: str):
        self.id = str(uuid.uuid4())
        self.name = name
        self.participant_id = None
        self.recipient_id = None
        self.recipient_name = None


def title(text: str) -> None:
    print(f"\n=== {text} ===")


def api(method: str, path: str, user: User, quiet: bool = False, **kwargs) -> httpx.Response:
    headers = {"Authorization": f"Bearer {user.id}", **kwargs.pop("headers", {})}
    resp = client.request(method, GATEWAY + path, headers=headers, **kwargs)
    if not quiet:
        body = resp.text if len(resp.text) < 300 else resp.text[:300] + "..."
        print(f"  {user.name}: {method} {path} -> {resp.status_code} {body}")
    return resp


def wait_for(check, what: str, timeout: float = 30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            result = check()
        except httpx.HTTPError:
            result = None
        if result:
            return result
        time.sleep(1)
    raise SystemExit(f"  НЕ ДОЖДАЛИСЬ: {what}")


def address(city: str) -> dict:
    return {"postalCode": "101000", "city": city, "street": "Тверская улица", "house": "1", "phone": "+79990000000"}


def setup_group(names: list[str]) -> tuple[str, list[User]]:
    """Организатор создает группу, остальные вступают, регистрация закрывается, ждем жеребьевку."""
    users = [User(n) for n in names]
    org = users[0]
    now = time.time()
    fmt = lambda t: time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime(t))  # noqa: E731
    group = api("POST", "/api/v1/groups", org, json={
        "name": "Новый год с друзьями", "budget": {"amount": 200000, "currency": "RUB"},
        "registrationDeadline": fmt(now + 86400), "giftDeadline": fmt(now + 7 * 86400),
        "organizer": {"displayName": org.name, "email": "org@example.com", "telegramChatId": "1001",
                      "deliveryAddress": address("Москва")}}).json()
    group_id = group["id"]
    org.participant_id = group["organizerParticipantId"]
    for i, u in enumerate(users[1:], start=2):
        p = api("POST", f"/api/v1/groups/{group_id}/participants", u, json={
            "inviteCode": group["inviteCode"], "displayName": u.name, "email": f"user{i}@example.com",
            "deliveryAddress": address("Казань")}).json()
        u.participant_id = p["id"]
    api("POST", f"/api/v1/groups/{group_id}/close-registration", org)
    print("  ждем жеребьевку (событие group.registration-closed -> Draw Service)...")
    for u in users:
        r = wait_for(lambda: (x := api("GET", f"/api/v1/groups/{group_id}/draw/my-recipient", u, quiet=True))
                     .status_code == 200 and x.json(), "результат жеребьевки")
        u.recipient_id, u.recipient_name = r["recipientParticipantId"], r["recipientDisplayName"]
        print(f"  {u.name} дарит -> {u.recipient_name}")
    wait_for(lambda: api("GET", f"/api/v1/groups/{group_id}", org, quiet=True).json()["status"] == "DRAWN",
             "статус группы DRAWN")
    print("  группа перешла в DRAWN (событие draw.completed -> Group Service)")
    return group_id, users


def order_gift(group_id: str, santa: User, product_id: str, token: str = "tok_visa") -> dict:
    return api("POST", f"/api/v1/groups/{group_id}/gift-orders", santa,
               headers={"Idempotency-Key": str(uuid.uuid4())},
               json={"productId": product_id, "paymentMethodToken": token}).json()


def wait_order(group_id: str, santa: User, statuses: tuple, timeout: float = 30) -> dict:
    def check():
        r = api("GET", f"/api/v1/groups/{group_id}/gift-orders/my", santa, quiet=True)
        return r.status_code == 200 and r.json()["status"] in statuses and r.json()
    o = wait_for(check, f"статус заказа {statuses}", timeout)
    print(f"  заказ {o['id']}: {o['status']}" + (f", причина {o['failureReason']}" if o["failureReason"] else ""))
    return o


def marketplace_orders_for(gift_order_id: str) -> list:
    return [o for o in client.get(f"{MARKETPLACE}/admin/orders").json() if o["externalOrderId"] == gift_order_id]


def last_hold() -> dict:
    return client.get(f"{PROVIDER}/admin/holds").json()[-1]


# ---------- сценарии ----------

def scenario_success() -> None:
    title("Сценарий 0. Успешный заказ подарка")
    group_id, users = setup_group(["Алиса", "Маша", "Анзор", "Алена"])
    santa = users[0]
    recipient = next(u for u in users if u.participant_id == santa.recipient_id)

    print("  каталог в пределах бюджета 2000 руб.:")
    products = api("GET", f"/api/v1/groups/{group_id}/catalog/products", santa, quiet=True).json()["items"]
    for p in products:
        print(f"    {p['productId']}  {p['name']}  {p['price']['amount'] // 100} руб.")

    key = str(uuid.uuid4())
    body = {"productId": "p-001", "paymentMethodToken": "tok_visa"}
    first = api("POST", f"/api/v1/groups/{group_id}/gift-orders", santa, headers={"Idempotency-Key": key}, json=body)
    second = api("POST", f"/api/v1/groups/{group_id}/gift-orders", santa, headers={"Idempotency-Key": key}, json=body)
    print(f"  повтор с тем же Idempotency-Key вернул тот же заказ: {first.json()['id'] == second.json()['id']}")
    other = api("POST", f"/api/v1/groups/{group_id}/gift-orders", santa,
                headers={"Idempotency-Key": str(uuid.uuid4())}, json=body)
    print(f"  второй заказ с другим ключом: {other.json()['code']} (бизнес-правило 3)")

    order = wait_order(group_id, santa, ("PAID", "FAILED"))
    mp_order = marketplace_orders_for(order["id"])[0]
    print(f"  на маркетплейсе заказ {mp_order['orderId']} на имя {mp_order['recipientName']} "
          f"({mp_order['deliveryAddress']['city']}); Санта адрес не видел")

    client.post(f"{MARKETPLACE}/admin/orders/{mp_order['orderId']}/ship")
    wait_order(group_id, santa, ("SHIPPED",))
    print("  подопечный пытается выйти из группы, когда подарок уже в пути:")
    wait_for(lambda: api("DELETE", f"/api/v1/groups/{group_id}/participants/me", recipient).status_code == 409,
             "GIFT_ALREADY_SHIPPED")
    client.post(f"{MARKETPLACE}/admin/orders/{mp_order['orderId']}/deliver")
    wait_order(group_id, santa, ("DELIVERED",))
    print("  уведомления: docker compose logs notification-service")


def scenario_out_of_stock() -> None:
    title("Сбой 1. Товар закончился после холда")
    group_id, users = setup_group(["Настя", "Полина", "Аня"])
    santa = users[0]
    client.post(f"{MARKETPLACE}/admin/fail-next-order", json={"code": "OUT_OF_STOCK"})
    print("  маркетплейс откажет в следующем заказе (OUT_OF_STOCK)")
    order_gift(group_id, santa, "p-005")
    wait_order(group_id, santa, ("FAILED",))
    print(f"  холд у провайдера: {last_hold()['status']} (компенсация RELEASE_PAYMENT, деньги не списаны)")
    print("  Санта выбирает другой подарок:")
    order_gift(group_id, santa, "p-006")
    wait_order(group_id, santa, ("PAID",))


def scenario_crash() -> None:
    title("Сбой 2. Order Service упал посреди саги")
    group_id, users = setup_group(["Алена", "Маша", "Анзор"])
    santa = users[0]
    client.post(f"{ORDER_SERVICE}/internal/debug/crash-after-marketplace-order")
    print("  включено: Order Service упадет сразу после ответа маркетплейса, не сохранив его")
    order = order_gift(group_id, santa, "p-008")
    print("  ждем падения и перезапуска (restart: unless-stopped)...")
    order = wait_order(group_id, santa, ("PAID", "FAILED"), timeout=90)
    count = len(marketplace_orders_for(order["id"]))
    print(f"  заказов на маркетплейсе для этого подарка: {count} (повтор с ключом order-{{id}} не создал второй)")
    print("  подробности: docker compose logs order-service marketplace")


def scenario_leave() -> None:
    title("Сбой 3. Участник вышел после жеребьевки")
    group_id, users = setup_group(["Алиса", "Рома", "Полина", "Аня"])
    x = users[1]
    santa = next(u for u in users if u.recipient_id == x.participant_id)
    print(f"  X = {x.name}, его Санта S = {santa.name}, подопечный X: R = {x.recipient_name}")
    order_gift(group_id, santa, "p-002")
    wait_order(group_id, santa, ("PAID",))
    print(f"  {x.name} выходит из группы:")
    api("DELETE", f"/api/v1/groups/{group_id}/participants/me", x)
    wait_order(group_id, santa, ("CANCELLED",))
    print(f"  платеж у провайдера: {last_hold()['status']} (компенсации: отмена заказа и возврат денег)")
    new = wait_for(lambda: (r := api("GET", f"/api/v1/groups/{group_id}/draw/my-recipient", santa, quiet=True)
                            .json())["recipientParticipantId"] != x.participant_id and r, "перестройка пар")
    print(f"  новый подопечный {santa.name}: {new['recipientDisplayName']} (ожидали {x.recipient_name})")


SCENARIOS = {"success": scenario_success, "out-of-stock": scenario_out_of_stock,
             "crash": scenario_crash, "leave": scenario_leave}

if __name__ == "__main__":
    name = sys.argv[1] if len(sys.argv) > 1 else "all"
    for key, fn in SCENARIOS.items():
        if name in (key, "all"):
            fn()
    print("\nГотово.")
