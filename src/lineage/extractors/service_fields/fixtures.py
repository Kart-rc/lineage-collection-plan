"""Offline in-memory conformance fixtures for WP-23 (`go-assembly`, `kotlin-fields`)."""
from __future__ import annotations

from lineage.plugins import ConformanceFixture, InputRef, RepoView, UnitRef

from .common import normalized_expr_hash

_DEMO_PROTO = b"""syntax = "proto3";
package oteldemo;

service CartService {
    rpc GetCart(GetCartRequest) returns (Cart) {}
}
message CartItem {
    string product_id = 1;
    int32 quantity = 2;
}
message GetCartRequest { string user_id = 1; }
message Cart { string user_id = 1; repeated CartItem items = 2; }

service ProductCatalogService {
    rpc GetProduct(GetProductRequest) returns (Product) {}
}
message Product { string id = 1; Money price_usd = 5; }
message GetProductRequest { string id = 1; }

service CurrencyService {
    rpc Convert(CurrencyConversionRequest) returns (Money) {}
}
message Money {
    string currency_code = 1;
    int64 units = 2;
    int32 nanos = 3;
}
message CurrencyConversionRequest { Money from = 1; string to_code = 2; }

service PaymentService {
    rpc Charge(ChargeRequest) returns (ChargeResponse) {}
}
message CreditCardInfo {
    string credit_card_number = 1;
    int32 credit_card_cvv = 2;
    int32 credit_card_expiration_year = 3;
    int32 credit_card_expiration_month = 4;
}
message ChargeRequest { Money amount = 1; CreditCardInfo credit_card = 2; }
message ChargeResponse { string transaction_id = 1; }

message Address {
    string street_address = 1;
    string city = 2;
    string state = 3;
    string country = 4;
    string zip_code = 5;
}
message OrderItem { CartItem item = 1; Money cost = 2; }
message OrderResult {
    string order_id = 1;
    string shipping_tracking_id = 2;
    Money shipping_cost = 3;
    Address shipping_address = 4;
    repeated OrderItem items = 5;
}
message PlaceOrderRequest {
    string user_id = 1;
    string user_currency = 2;
    Address address = 3;
    string email = 5;
    CreditCardInfo credit_card = 6;
}
message PlaceOrderResponse { OrderResult order = 1; }
"""

_GO_FLAGS = b"""package flags
var EmitRawPii = struct{ Stringer interface{} }{ Stringer: stringer("emitRawPii") }
var KafkaQueueProblems = struct{ Stringer interface{} }{ Stringer: stringer("kafkaQueueProblems") }
var PaymentUnreachable = struct{ Stringer interface{} }{ Stringer: stringer("paymentUnreachable") }
"""

_GO_KAFKA = b"""package kafka
var Topic = getTopic()
func getTopic() string {
    return "orders"
}
"""

_GO_MAIN_TEMPLATE = """package main

type checkout struct {{
    shippingSvcAddr string
    emailSvcAddr string
    KafkaProducerClient sarama.AsyncProducer
    productCatalogSvcClient pb.ProductCatalogServiceClient
    cartSvcClient pb.CartServiceClient
    currencySvcClient pb.CurrencyServiceClient
    paymentSvcClient pb.PaymentServiceClient
    httpClient *http.Client
}}

type orderPrep struct {{
    orderItems []*pb.OrderItem
    cartItems []*pb.CartItem
    shippingCostLocalized *pb.Money
}}

func (cs *checkout) PlaceOrder(ctx context.Context, {req} *pb.PlaceOrderRequest) (*pb.PlaceOrderResponse, error) {{
    if flags.EmitRawPii.Value(ctx, openfeature.EvaluationContext{{}}) {{
        span.SetAttributes(
            attribute.String("user.email", {req}.GetEmail()),
            attribute.String("demo.payment.card_number", {req}.GetCreditCard().GetCreditCardNumber()),
            attribute.Int("demo.payment.card_cvv", int({req}.GetCreditCard().GetCreditCardCvv())),
        )
    }}
    orderID, _ := uuid.NewUUID()
    {prep}, _ := cs.prepareOrderItemsAndShippingQuoteFromCart(ctx, {req}.UserId, {req}.UserCurrency, {req}.Address)
    total := &pb.Money{{CurrencyCode: {req}.UserCurrency, Units: 0, Nanos: 0}}
    total = money.Must(money.Sum(total, {prep}.shippingCostLocalized))
    _, _ = cs.chargeCard(ctx, total, {req}.CreditCard)
    {ship_id}, _ := cs.shipOrder(ctx, {req}.Address, {prep}.cartItems)
    {res} := &pb.OrderResult{{
        OrderId: orderID.String(),
        ShippingTrackingId: {ship_id},
        ShippingCost: {prep}.shippingCostLocalized,
        ShippingAddress: {req}.Address,
        Items: {prep}.orderItems,
    }}
    if err := cs.sendOrderConfirmation(ctx, {req}.Email, {res}); err != nil {{
        return nil, err
    }}
    cs.sendToPostProcessor(ctx, {res})
    return &pb.PlaceOrderResponse{{Order: {res}}}, nil
}}

func (cs *checkout) prepareOrderItemsAndShippingQuoteFromCart(ctx context.Context, userID, userCurrency string, address *pb.Address) (orderPrep, error) {{
    var {out_var} orderPrep
    cartItems, _ := cs.getUserCart(ctx, userID)
    orderItems, _ := cs.prepOrderItems(ctx, cartItems, userCurrency)
    shippingUSD, _ := cs.quoteShipping(ctx, address, cartItems)
    shippingPrice, _ := cs.convertCurrency(ctx, shippingUSD, userCurrency)
    {out_var}.shippingCostLocalized = shippingPrice
    {out_var}.cartItems = cartItems
    {out_var}.orderItems = orderItems
    return {out_var}, nil
}}

func (cs *checkout) quoteShipping(ctx context.Context, address *pb.Address, items []*pb.CartItem) (*pb.Money, error) {{
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.shippingSvcAddr+"/get-quote", nil)
    var quoteResp struct {{
        CostUsd *pb.Money `json:"cost_usd"`
    }}
    if err := json.Unmarshal(nil, &quoteResp); err != nil {{
        return nil, err
    }}
    return quoteResp.CostUsd, nil
}}

func (cs *checkout) getUserCart(ctx context.Context, userID string) ([]*pb.CartItem, error) {{
    cart, _ := cs.cartSvcClient.GetCart(ctx, &pb.GetCartRequest{{UserId: userID}})
    return cart.GetItems(), nil
}}

func (cs *checkout) prepOrderItems(ctx context.Context, items []*pb.CartItem, userCurrency string) ([]*pb.OrderItem, error) {{
    {slice_var} := make([]*pb.OrderItem, len(items))
    for i, {it_var} := range items {{
        product, _ := cs.productCatalogSvcClient.GetProduct(ctx, &pb.GetProductRequest{{Id: {it_var}.GetProductId()}})
        {price_var}, _ := cs.convertCurrency(ctx, product.GetPriceUsd(), userCurrency)
        {slice_var}[i] = &pb.OrderItem{{
            Item: {it_var},
            Cost: {price_var},
        }}
    }}
    return {slice_var}, nil
}}

func (cs *checkout) convertCurrency(ctx context.Context, from *pb.Money, toCurrency string) (*pb.Money, error) {{
    result, _ := cs.currencySvcClient.Convert(ctx, &pb.CurrencyConversionRequest{{From: from, ToCode: toCurrency}})
    return result, nil
}}

func (cs *checkout) chargeCard(ctx context.Context, amount *pb.Money, {card_var} *pb.CreditCardInfo) (string, error) {{
    {pay_svc} := cs.paymentSvcClient
    if flags.PaymentUnreachable.Value(ctx, openfeature.EvaluationContext{{}}) {{
        {pay_svc} = pb.NewPaymentServiceClient(nil)
    }}
    resp, _ := {pay_svc}.Charge(ctx, &pb.ChargeRequest{{Amount: amount, CreditCard: {card_var}}})
    return resp.GetTransactionId(), nil
}}

func (cs *checkout) sendOrderConfirmation(ctx context.Context, email string, order *pb.OrderResult) error {{
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.emailSvcAddr+"/send_order_confirmation", nil)
    _ = req
    return nil
}}

func (cs *checkout) shipOrder(ctx context.Context, address *pb.Address, items []*pb.CartItem) (string, error) {{
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.shippingSvcAddr+"/ship-order", nil)
    var shipResp struct {{
        TrackingID string `json:"tracking_id"`
    }}
    if err := json.Unmarshal(nil, &shipResp); err != nil {{
        return "", err
    }}
    return shipResp.TrackingID, nil
}}

func (cs *checkout) sendToPostProcessor(ctx context.Context, result *pb.OrderResult) {{
    message, _ := proto.Marshal(result)
    msg := sarama.ProducerMessage{{
        Topic: kafka.Topic,
        Value: sarama.ByteEncoder(message),
    }}
    _ = flags.KafkaQueueProblems.Value(ctx, openfeature.EvaluationContext{{}})
    _ = msg
}}
"""


def _go_expected_edges() -> tuple[dict, ...]:
    edges: list[dict] = []

    def add_derives(from_ns: str, from_name: str, to_ns: str, to_name: str, from_f: str, to_f: str, subtype: str, tmpl: str, cond: str | None = None):
        eh = normalized_expr_hash(subtype, [f"{from_ns}/{from_name}#{from_f}"], f"{to_ns}/{to_name}#{to_f}", tmpl)
        edge: dict = {
            "type": "DERIVES",
            "from": {"namespace": from_ns, "name": from_name},
            "to": {"namespace": to_ns, "name": to_name},
            "elements": [{"from": from_f, "to": to_f, "class": "DIRECT", "subtype": subtype, "exprHash": eh}],
        }
        if cond is not None:
            edge["condition"] = cond
        edges.append(edge)

    # 3 flags
    for key in ("emitRawPii", "paymentUnreachable", "kafkaQueueProblems"):
        edges.append({"type": "CONFIGURES", "from": {"namespace": "flag://otel-demo", "name": key}, "to": {"namespace": "svc://otel-demo", "name": "checkout"}})

    # 7 service edges (6 CALLS + 1 PRODUCES)
    for target in ("cart", "product-catalog", "currency", "payment", "shipping", "email"):
        edges.append({"type": "CALLS", "from": {"namespace": "svc://otel-demo", "name": "checkout"}, "to": {"namespace": "svc://otel-demo", "name": target}})
    edges.append({"type": "PRODUCES", "from": {"namespace": "svc://otel-demo", "name": "checkout"}, "to": {"namespace": "kafka://otel-demo", "name": "orders"}})

    # 3 emitRawPii conditional span edges
    cond = "flag://otel-demo/emitRawPii == on"
    add_derives("api://otel-demo", "checkout/PlaceOrder/request", "otel://otel-demo", "checkout/span", "email", "user.email", "IDENTITY", "spanAttr(user.email)", cond)
    add_derives("api://otel-demo", "checkout/PlaceOrder/request", "otel://otel-demo", "checkout/span", "credit_card.credit_card_number", "demo.payment.card_number", "IDENTITY", "spanAttr(demo.payment.card_number)", cond)
    add_derives("api://otel-demo", "checkout/PlaceOrder/request", "otel://otel-demo", "checkout/span", "credit_card.credit_card_cvv", "demo.payment.card_cvv", "IDENTITY", "spanAttr(demo.payment.card_cvv)", cond)

    # 4 credit_card pass-throughs to payment
    for f in ("credit_card_number", "credit_card_cvv", "credit_card_expiration_year", "credit_card_expiration_month"):
        add_derives(
            "api://otel-demo",
            "checkout/PlaceOrder/request",
            "api://otel-demo",
            "payment/Charge/request",
            f"credit_card.{f}",
            f"credit_card.{f}",
            "IDENTITY",
            f"assign(credit_card.{f})",
        )

    # 14 orders fields
    for f in ("street_address", "city", "state", "country", "zip_code"):
        add_derives(
            "api://otel-demo",
            "checkout/PlaceOrder/request",
            "kafka://otel-demo",
            "orders",
            f"address.{f}",
            f"shipping_address.{f}",
            "IDENTITY",
            f"assign(shipping_address.{f})",
        )
    add_derives(
        "api://otel-demo",
        "shipping/POST%20/ship-order/response",
        "kafka://otel-demo",
        "orders",
        "tracking_id",
        "shipping_tracking_id",
        "IDENTITY",
        "assign(shipping_tracking_id)",
    )
    for f in ("units", "nanos"):
        add_derives(
            "api://otel-demo",
            "shipping/POST%20/get-quote/response",
            "kafka://otel-demo",
            "orders",
            f"cost_usd.{f}",
            f"shipping_cost.{f}",
            "TRANSFORMATION",
            f"convertCurrency(cost_usd.{f})",
        )
        add_derives(
            "api://otel-demo",
            "product-catalog/GetProduct/response",
            "kafka://otel-demo",
            "orders",
            f"price_usd.{f}",
            f"items[].cost.{f}",
            "TRANSFORMATION",
            f"convertCurrency(price_usd.{f})",
        )
    add_derives(
        "api://otel-demo",
        "checkout/PlaceOrder/request",
        "kafka://otel-demo",
        "orders",
        "user_currency",
        "shipping_cost.currency_code",
        "TRANSFORMATION",
        "convertCurrency(user_currency)",
    )
    add_derives(
        "api://otel-demo",
        "checkout/PlaceOrder/request",
        "kafka://otel-demo",
        "orders",
        "user_currency",
        "items[].cost.currency_code",
        "TRANSFORMATION",
        "convertCurrency(user_currency)",
    )
    for f in ("product_id", "quantity"):
        add_derives(
            "api://otel-demo",
            "cart/GetCart/response",
            "kafka://otel-demo",
            "orders",
            f"items[].{f}",
            f"items[].item.{f}",
            "IDENTITY",
            f"assign(items[].item.{f})",
        )
    return tuple(edges)


def go_conformance_fixture() -> ConformanceFixture:
    commit = "a" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "services": [{"name": "checkout", "path": "src/checkout", "language": "go", "extractors": ["go-assembly"]}],
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    main_orig = _GO_MAIN_TEMPLATE.format(
        req="req",
        prep="prep",
        ship_id="shippingTrackingID",
        res="orderResult",
        out_var="out",
        slice_var="out",
        it_var="item",
        price_var="price",
        card_var="paymentInfo",
        pay_svc="paymentService",
    ).encode()
    main_reformatted = (
        "// reformatted fixture\n"
        + main_orig.decode().replace("    ", "        ").replace("\n\n", "\n/* gap */\n")
    ).encode()
    main_renamed = _GO_MAIN_TEMPLATE.format(
        req="orderReq",
        prep="prepared",
        ship_id="trackingCode",
        res="payloadMsg",
        out_var="prepOut",
        slice_var="resultItems",
        it_var="cartItem",
        price_var="unitPrice",
        card_var="cardInfo",
        pay_svc="payClient",
    ).encode()

    base_files = {
        "pb/demo.proto": _DEMO_PROTO,
        "src/checkout/main.go": main_orig,
        "src/checkout/kafka/producer.go": _GO_KAFKA,
        "src/checkout/flags/flags_gen.go": _GO_FLAGS,
    }
    repo = RepoView(commit, ts, base_files, config=cfg)
    reformatted = RepoView(commit, ts, {**base_files, "src/checkout/main.go": main_reformatted}, config=cfg)
    renamed = RepoView(commit, ts, {**base_files, "src/checkout/main.go": main_renamed}, config=cfg)
    unit = UnitRef(
        urn="unit://git/opentelemetry-demo/src/checkout",
        path="src/checkout",
        files=("src/checkout/flags/flags_gen.go", "src/checkout/kafka/producer.go", "src/checkout/main.go"),
        name="checkout",
        kind="services",
        environment="otel-demo",
        input_refs=(InputRef("pb/demo.proto"),),
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, unit.input_refs)
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=_go_expected_edges(),
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=2.0,
    )


_KOTLIN_TEMPLATE = """package frauddetection

val {topic_var}: String = System.getenv("KAFKA_TOPIC") ?: "orders"
const val groupID = "fraud-detection"

fun main() {{
    val consumer = KafkaConsumer<String, ByteArray>(props).apply {{
        subscribe(listOf({topic_var}))
    }}
    if (getFeatureFlagValue("kafkaQueueProblems") > 0) {{
        Thread.sleep(1000)
    }}
    val {orders_var} = OrderResult.parseFrom(record.value())
    logger.info("Consumed record with orderId: ${{{orders_var}.orderId}}")
}}

fun getFeatureFlagValue({ff_param}: String): Int {{
    return client.getIntegerValue({ff_param}, 0)
}}
"""


def kotlin_conformance_fixture() -> ConformanceFixture:
    commit = "b" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "services": [{"name": "fraud-detection", "path": "src/fraud-detection", "language": "kotlin", "extractors": ["kotlin-fields"]}],
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    kt_path = "src/fraud-detection/src/main/kotlin/frauddetection/main.kt"
    orig = _KOTLIN_TEMPLATE.format(topic_var="topic", orders_var="orders", ff_param="ff").encode()
    reformatted = (
        "/* reformatted */\n" + orig.decode().replace("    ", "  ").replace("\n", "\n\n")
    ).encode()
    renamed = _KOTLIN_TEMPLATE.format(topic_var="kafkaTopic", orders_var="orderMsg", ff_param="flagKey").encode()

    base_files = {"pb/demo.proto": _DEMO_PROTO, kt_path: orig}
    repo = RepoView(commit, ts, base_files, config=cfg)
    unit = UnitRef(
        urn="unit://git/opentelemetry-demo/src/fraud-detection",
        path="src/fraud-detection",
        files=(kt_path,),
        name="fraud-detection",
        kind="services",
        environment="otel-demo",
        input_refs=(InputRef("pb/demo.proto"),),
    )
    expected = (
        {
            "type": "CONSUMES",
            "from": {"namespace": "kafka://otel-demo", "name": "orders"},
            "to": {"namespace": "svc://otel-demo", "name": "fraud-detection"},
            "columns": ["order_id"],
        },
        {
            "type": "CONFIGURES",
            "from": {"namespace": "flag://otel-demo", "name": "kafkaQueueProblems"},
            "to": {"namespace": "svc://otel-demo", "name": "fraud-detection"},
        },
    )
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=expected,
        reformatted=RepoView(commit, ts, {"pb/demo.proto": _DEMO_PROTO, kt_path: reformatted}, config=cfg),
        renamed=RepoView(commit, ts, {"pb/demo.proto": _DEMO_PROTO, kt_path: renamed}, config=cfg),
        unreadable=UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, unit.input_refs),
        minimum_precision=0.90,
        minimum_recall=0.90,
        deadline_seconds=2.0,
    )
