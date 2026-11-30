"""Tier 1 E2E Feature Coverage Suite (54 isolated happy-path tests: 6 per FA1..FA9).

Strictly opaque-box and collection-safe: zero top-level imports of Wave 2-5
modules. Unimplemented public boundaries raise `ContractNotImplementedError`.
"""
from __future__ import annotations

from datetime import datetime, timezone
import json
from pathlib import Path
import re
import sys
from typing import Any

from jsonschema import Draft202012Validator, ValidationError
import pytest
import yaml

from lineage.archive import EventArchive
from lineage.evidence import EvidenceEmitter, prepare_event
from lineage.graph import BitemporalGraph
from lineage.pipeline import RuntimePipeline
from lineage.plugins import ConformanceFixture, check_conformance
from lineage.urn import normalize

_E2E_DIR = str(Path(__file__).resolve().parent)
if _E2E_DIR not in sys.path:
    sys.path.insert(0, _E2E_DIR)

from helpers import (
    ApiProbe,
    ContractNotImplementedError,
    assert_zero_payload_sentinels,
    compute_precision_recall,
    extract_unit_events,
    require_extractor,
    require_public_module,
    run_ci_scan,
    run_cli,
    validate_schema,
)

pytestmark = [pytest.mark.e2e, pytest.mark.tier1]

BASE_NS = int(datetime(2026, 11, 27, 14, 17, tzinfo=timezone.utc).timestamp()) * 1_000_000_000
SEMVER_PRODUCER_RE = re.compile(
    r"^[a-z0-9][a-z0-9._/-]*@[0-9]+\.[0-9]+\.[0-9]+([-+][0-9A-Za-z.-]+)?$"
)


def _require_any_module(candidates: tuple[str, ...], *, wp: str, req: str):
    last_err: ContractNotImplementedError | None = None
    for mod_name in candidates:
        try:
            return require_public_module(mod_name, wp=wp, req=req)
        except ContractNotImplementedError as exc:
            last_err = exc
    assert last_err is not None
    raise last_err


def _otlp_attrs(**values: str) -> list[dict[str, Any]]:
    return [
        {"key": k.replace("__", "."), "value": {"stringValue": v}}
        for k, v in values.items()
    ]


def _otlp_span(
    trace_id: str,
    span_id: str,
    kind: int,
    *,
    parent: str = "",
    offset_ns: int = 0,
    attrs: list[dict[str, Any]] | None = None,
) -> dict[str, Any]:
    return {
        "traceId": trace_id,
        "spanId": span_id,
        "parentSpanId": parent,
        "kind": kind,
        "startTimeUnixNano": str(BASE_NS + offset_ns),
        "attributes": attrs or [],
    }


def _edge_urn(endpoint: dict[str, str], field: str | None = None) -> str:
    base = f"{endpoint['namespace']}/{endpoint['name']}"
    return f"{base}#{field}" if field else base


# ============================================================================
# FA1: Wave 2 Static & Model-Assisted Extractors (WP-20..25, 28, 29)
# ============================================================================


def test_fa1_dbt_sql_golden_and_bl5_indirect_edges(
    discovered_plugins,
    fixtures_dir: Path,
    golden_dbt: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    extractor = require_extractor(discovered_plugins, "dbt-sql", wp="WP-20", req="BL-5")
    dbt_root = fixtures_dir / "dbt"
    files: dict[str, str] = {
        ".lineage.yaml": (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(
            encoding="utf-8"
        )
    }
    for src_path in sorted(dbt_root.rglob("*")):
        if src_path.is_file():
            rel = src_path.relative_to(fixtures_dir.parent.parent).as_posix()
            files[rel] = src_path.read_text(encoding="utf-8")

    repo_dir, commit = e2e_git_repo(files, message="dbt project fixture")
    events = extract_unit_events(
        extractor,
        repo_dir,
        commit,
        ["fixtures/otel-demo-3.1.0/dbt"],
        schemas=schemas,
    )
    assert events, "dbt-sql extractor produced no envelope-v2 events"

    observed_edges: set[tuple[str, str | None, str, str]] = set()
    indirect_edges: list[dict[str, Any]] = []
    for ev in events:
        edge = ev["edge"]
        if edge["type"] != "DERIVES":
            continue
        for elem in edge.get("elements", []):
            from_urn = _edge_urn(edge["from"], elem.get("from"))
            to_urn = _edge_urn(edge["to"], elem.get("to"))
            observed_edges.add((from_urn, to_urn, elem["class"], elem["subtype"]))
            if elem["class"] == "INDIRECT":
                assert elem["to"] is None
                indirect_edges.append(elem)

    expected_edges = {
        (e["from"], e["to"], e["class"], e["subtype"])
        for e in golden_dbt["field_edges"]
    }
    precision, recall = compute_precision_recall(observed_edges, expected_edges)
    assert precision >= 0.90
    assert recall >= 0.90
    assert len(indirect_edges) == golden_dbt["bl5_size_check"]["indirect_edges_expected"]


def test_fa1_protobuf_field_number_nodes(
    discovered_plugins,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    extractor = require_extractor(discovered_plugins, "protobuf", wp="WP-21", req="BL-1")
    proto_src = """syntax = "proto3";
package oteldemo;

message Money {
  string currency_code = 1;
  int64 units = 2;
  int32 nanos = 3;
}

message Address {
  string street_address = 1;
  string city = 2;
  string state = 3;
  string country = 4;
  int32 zip_code = 5;
}

message CartItem {
  string product_id = 1;
  int32 quantity = 2;
}

message OrderItem {
  CartItem item = 1;
  Money cost = 2;
}

message OrderResult {
  string order_id = 1;
  string shipping_tracking_id = 2;
  Money shipping_cost = 3;
  Address shipping_address = 4;
  repeated OrderItem items = 5;
}
"""
    lineage_yaml = """version: 1
repository: opentelemetry-demo
environment: otel-demo
owner: team-platform
schemas:
  - {kind: protobuf, path: pb/demo.proto}
"""
    repo_dir, commit = e2e_git_repo(
        {".lineage.yaml": lineage_yaml, "pb/demo.proto": proto_src},
        message="protobuf schema fixture",
    )
    events = extract_unit_events(extractor, repo_dir, commit, ["pb/demo.proto"], schemas=schemas)
    assert events, "protobuf extractor produced no events"
    serialized = json.dumps(events)
    assert "items[].cost.units" in serialized or "shipping_address.zip_code" in serialized


def test_fa1_pyflink_feast_mlflow_discovery_and_extraction(
    discovered_plugins,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    pyflink = require_extractor(discovered_plugins, "pyflink", wp="WP-22", req="BL-3")
    feast = require_extractor(discovered_plugins, "feast", wp="WP-25", req="BL-3")
    mlflow = require_extractor(discovered_plugins, "mlflow", wp="WP-25", req="BL-3")

    lineage_yaml = """version: 1
repository: fraud-detection-mlops
environment: complement
owner: team-risk
projects:
  - {kind: pyflink, path: src/fraud_detection/stream}
  - {kind: feast, path: src/fraud_detection/features}
  - {kind: mlflow, path: src/fraud_detection/training}
"""
    files = {
        ".lineage.yaml": lineage_yaml,
        "src/fraud_detection/stream/job.py": (
            "from pyflink.table import TableEnvironment\n"
            "def run(t_env):\n"
            "    t_env.execute_sql('INSERT INTO enriched_tx SELECT tx_id, amount FROM raw_tx')\n"
        ),
        "src/fraud_detection/features/registry.py": (
            "from datetime import timedelta\n"
            "FEATURE_TTL = timedelta(hours=1)\n"
            "FEATURES = ['orig_txn_count_1h', 'orig_balance_error']\n"
        ),
        "src/fraud_detection/training/MLmodel": (
            "artifact_path: model\n"
            "signature:\n"
            "  inputs: '[{\"name\": \"orig_txn_count_1h\", \"type\": \"long\"}]'\n"
            "  outputs: '[{\"type\": \"tensor\"}]'\n"
        ),
    }
    repo_dir, commit = e2e_git_repo(files, message="complement mlops fixture")

    stream_events = extract_unit_events(
        pyflink, repo_dir, commit, ["src/fraud_detection/stream"], schemas=schemas
    )
    feast_events = extract_unit_events(
        feast, repo_dir, commit, ["src/fraud_detection/features"], schemas=schemas
    )
    mlflow_events = extract_unit_events(
        mlflow, repo_dir, commit, ["src/fraud_detection/training"], schemas=schemas
    )
    assert stream_events and feast_events and mlflow_events


def test_fa1_go_assembly_and_kotlin_fields_checkout_18_edges_and_emit_raw_pii(
    discovered_plugins,
    golden_graph: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    go_ext = require_extractor(discovered_plugins, "go-assembly", wp="WP-23", req="BL-2")
    kt_ext = require_extractor(discovered_plugins, "kotlin-fields", wp="WP-23", req="BL-3")

    demo_proto = """syntax = "proto3";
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
    flags_go = """package flags
var EmitRawPii = struct{ Stringer interface{} }{ Stringer: stringer("emitRawPii") }
var KafkaQueueProblems = struct{ Stringer interface{} }{ Stringer: stringer("kafkaQueueProblems") }
var PaymentUnreachable = struct{ Stringer interface{} }{ Stringer: stringer("paymentUnreachable") }
"""
    kafka_go = """package kafka
var Topic = getTopic()
func getTopic() string {
    return "orders"
}
"""
    checkout_go = """package main

type checkout struct {
    shippingSvcAddr string
    emailSvcAddr string
    KafkaProducerClient sarama.AsyncProducer
    productCatalogSvcClient pb.ProductCatalogServiceClient
    cartSvcClient pb.CartServiceClient
    currencySvcClient pb.CurrencyServiceClient
    paymentSvcClient pb.PaymentServiceClient
    httpClient *http.Client
}

type orderPrep struct {
    orderItems []*pb.OrderItem
    cartItems []*pb.CartItem
    shippingCostLocalized *pb.Money
}

func (cs *checkout) PlaceOrder(ctx context.Context, req *pb.PlaceOrderRequest) (*pb.PlaceOrderResponse, error) {
    if flags.EmitRawPii.Value(ctx, openfeature.EvaluationContext{}) {
        span.SetAttributes(
            attribute.String("user.email", req.GetEmail()),
            attribute.String("demo.payment.card_number", req.GetCreditCard().GetCreditCardNumber()),
            attribute.Int("demo.payment.card_cvv", int(req.GetCreditCard().GetCreditCardCvv())),
        )
    }
    orderID, _ := uuid.NewUUID()
    prep, _ := cs.prepareOrderItemsAndShippingQuoteFromCart(ctx, req.UserId, req.UserCurrency, req.Address)
    total := &pb.Money{CurrencyCode: req.UserCurrency, Units: 0, Nanos: 0}
    total = money.Must(money.Sum(total, prep.shippingCostLocalized))
    _, _ = cs.chargeCard(ctx, total, req.CreditCard)
    shippingTrackingID, _ := cs.shipOrder(ctx, req.Address, prep.cartItems)
    orderResult := &pb.OrderResult{
        OrderId: orderID.String(),
        ShippingTrackingId: shippingTrackingID,
        ShippingCost: prep.shippingCostLocalized,
        ShippingAddress: req.Address,
        Items: prep.orderItems,
    }
    if err := cs.sendOrderConfirmation(ctx, req.Email, orderResult); err != nil {
        return nil, err
    }
    cs.sendToPostProcessor(ctx, orderResult)
    return &pb.PlaceOrderResponse{Order: orderResult}, nil
}

func (cs *checkout) prepareOrderItemsAndShippingQuoteFromCart(ctx context.Context, userID, userCurrency string, address *pb.Address) (orderPrep, error) {
    var out orderPrep
    cartItems, _ := cs.getUserCart(ctx, userID)
    orderItems, _ := cs.prepOrderItems(ctx, cartItems, userCurrency)
    shippingUSD, _ := cs.quoteShipping(ctx, address, cartItems)
    shippingPrice, _ := cs.convertCurrency(ctx, shippingUSD, userCurrency)
    out.shippingCostLocalized = shippingPrice
    out.cartItems = cartItems
    out.orderItems = orderItems
    return out, nil
}

func (cs *checkout) quoteShipping(ctx context.Context, address *pb.Address, items []*pb.CartItem) (*pb.Money, error) {
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.shippingSvcAddr+"/get-quote", nil)
    var quoteResp struct {
        CostUsd *pb.Money `json:"cost_usd"`
    }
    if err := json.Unmarshal(nil, &quoteResp); err != nil {
        return nil, err
    }
    _ = req
    return quoteResp.CostUsd, nil
}

func (cs *checkout) getUserCart(ctx context.Context, userID string) ([]*pb.CartItem, error) {
    cart, _ := cs.cartSvcClient.GetCart(ctx, &pb.GetCartRequest{UserId: userID})
    return cart.GetItems(), nil
}

func (cs *checkout) prepOrderItems(ctx context.Context, items []*pb.CartItem, userCurrency string) ([]*pb.OrderItem, error) {
    out := make([]*pb.OrderItem, len(items))
    for i, item := range items {
        product, _ := cs.productCatalogSvcClient.GetProduct(ctx, &pb.GetProductRequest{Id: item.GetProductId()})
        price, _ := cs.convertCurrency(ctx, product.GetPriceUsd(), userCurrency)
        out[i] = &pb.OrderItem{
            Item: item,
            Cost: price,
        }
    }
    return out, nil
}

func (cs *checkout) convertCurrency(ctx context.Context, from *pb.Money, toCurrency string) (*pb.Money, error) {
    result, _ := cs.currencySvcClient.Convert(ctx, &pb.CurrencyConversionRequest{From: from, ToCode: toCurrency})
    return result, nil
}

func (cs *checkout) chargeCard(ctx context.Context, amount *pb.Money, paymentInfo *pb.CreditCardInfo) (string, error) {
    paymentService := cs.paymentSvcClient
    if flags.PaymentUnreachable.Value(ctx, openfeature.EvaluationContext{}) {
        paymentService = pb.NewPaymentServiceClient(nil)
    }
    resp, _ := paymentService.Charge(ctx, &pb.ChargeRequest{Amount: amount, CreditCard: paymentInfo})
    return resp.GetTransactionId(), nil
}

func (cs *checkout) sendOrderConfirmation(ctx context.Context, email string, order *pb.OrderResult) error {
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.emailSvcAddr+"/send_order_confirmation", nil)
    _ = req
    return nil
}

func (cs *checkout) shipOrder(ctx context.Context, address *pb.Address, items []*pb.CartItem) (string, error) {
    req, _ := http.NewRequestWithContext(ctx, "POST", cs.shippingSvcAddr+"/ship-order", nil)
    var shipResp struct {
        TrackingID string `json:"tracking_id"`
    }
    if err := json.Unmarshal(nil, &shipResp); err != nil {
        return "", err
    }
    _ = req
    return shipResp.TrackingID, nil
}

func (cs *checkout) sendToPostProcessor(ctx context.Context, result *pb.OrderResult) {
    message, _ := proto.Marshal(result)
    msg := sarama.ProducerMessage{
        Topic: kafka.Topic,
        Value: sarama.ByteEncoder(message),
    }
    _ = flags.KafkaQueueProblems.Value(ctx, openfeature.EvaluationContext{})
    _ = msg
}
"""
    fraud_kt = """package frauddetection
fun consume(record: ConsumerRecord<String, ByteArray>) {
    consumer.subscribe(listOf("orders"))
    val order = OrderResult.parseFrom(record.value())
    logger.info(order.orderId)
}
"""
    lineage_yaml = """version: 1
repository: opentelemetry-demo
environment: otel-demo
owner: team-platform
services:
  - {name: checkout, path: src/checkout, language: go, extractors: [go-assembly]}
  - {name: fraud-detection, path: src/fraud-detection, language: kotlin, extractors: [kotlin-fields]}
schemas:
  - {kind: protobuf, path: pb/demo.proto}
"""
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": lineage_yaml,
            "pb/demo.proto": demo_proto,
            "src/checkout/flags/flags_gen.go": flags_go,
            "src/checkout/kafka/producer.go": kafka_go,
            "src/checkout/main.go": checkout_go,
            "src/fraud-detection/src/main/kotlin/frauddetection/main.kt": fraud_kt,
        },
        message="checkout and fraud-detection fixture",
    )
    go_events = extract_unit_events(go_ext, repo_dir, commit, ["src/checkout"], schemas=schemas)
    kt_events = extract_unit_events(
        kt_ext, repo_dir, commit, ["src/fraud-detection"], schemas=schemas
    )
    assert go_events and kt_events

    expected_checkout = {
        (normalize(e["from"]), normalize(e["to"]), e["class"], e["subtype"])
        for e in golden_graph["field_edges"]
        if e["evidence"]["path"] == "src/checkout/main.go"
    }
    assert len(expected_checkout) == 18

    expected_gated = {
        (normalize(e["from"]), normalize(e["to"]), e["condition"])
        for e in golden_graph["gated_field_edges"]
        if e["evidence"]["path"] == "src/checkout/main.go"
    }
    assert len(expected_gated) == 3

    observed_checkout: set[tuple[str, str | None, str, str]] = set()
    observed_gated: set[tuple[str, str, str]] = set()
    gated_conditions: set[str] = set()
    for ev in go_events:
        edge = ev["edge"]
        cond = edge.get("condition")
        if cond:
            gated_conditions.add(cond)
        for elem in edge.get("elements", []):
            from_urn = normalize(_edge_urn(edge["from"], elem.get("from")))
            to_urn = normalize(_edge_urn(edge["to"], elem.get("to")))
            if "credit_card" in from_urn and edge["to"]["namespace"] == "kafka://otel-demo":
                pytest.fail(f"Must-not-flow violation emitted by go-assembly: {from_urn} -> {to_urn}")
            if cond:
                observed_gated.add((from_urn, to_urn, cond))
            else:
                observed_checkout.add((from_urn, to_urn, elem["class"], elem["subtype"]))

    precision, recall = compute_precision_recall(observed_checkout, expected_checkout)
    assert precision >= 0.90
    assert recall >= 0.90
    assert "flag://otel-demo/emitRawPii == on" in gated_conditions
    assert expected_gated.issubset(observed_gated)


def test_fa1_ef_core_orm_accounting_17_edges(
    discovered_plugins,
    golden_graph: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    orm_ext = require_extractor(discovered_plugins, "ef-core-orm", wp="WP-24", req="BL-2")
    demo_proto = """syntax = "proto3";
package oteldemo;

message CartItem { string product_id = 1; int32 quantity = 2; }
message Money { string currency_code = 1; int64 units = 2; int32 nanos = 3; }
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
"""
    init_sql = """CREATE DATABASE astronomy_db OWNER astronomy_user;
CREATE SCHEMA accounting;
CREATE TABLE accounting."order" (order_id TEXT PRIMARY KEY);
CREATE TABLE accounting.shipping (
    shipping_tracking_id TEXT PRIMARY KEY,
    shipping_cost_currency_code TEXT NOT NULL,
    shipping_cost_units BIGINT NOT NULL,
    shipping_cost_nanos INT NOT NULL,
    street_address TEXT,
    city TEXT,
    state TEXT,
    country TEXT,
    zip_code TEXT,
    order_id TEXT NOT NULL
);
CREATE TABLE accounting.orderitem (
    item_cost_currency_code TEXT NOT NULL,
    item_cost_units BIGINT NOT NULL,
    item_cost_nanos INT NOT NULL,
    product_id TEXT NOT NULL,
    quantity INT NOT NULL,
    order_id TEXT NOT NULL
);
"""
    entities_cs = """using Microsoft.EntityFrameworkCore;
using System.ComponentModel.DataAnnotations.Schema;

namespace Accounting;

[Table("shipping", Schema = "accounting")]
internal class ShippingEntity
{
    public required string ShippingTrackingId { get; set; }
    public required string ShippingCostCurrencyCode { get; set; }
    public required long ShippingCostUnits { get; set; }
    public required int ShippingCostNanos { get; set; }
    public required string StreetAddress { get; set; }
    public required string City { get; set; }
    public required string State { get; set; }
    public required string Country { get; set; }
    public required string ZipCode { get; set; }
    public required string OrderId { get; set; }
}

[Table("orderitem", Schema = "accounting")]
internal class OrderItemEntity
{
    public required string ItemCostCurrencyCode { get; set; }
    public required long ItemCostUnits { get; set; }
    public required int ItemCostNanos { get; set; }
    public required string ProductId { get; set; }
    public required int Quantity { get; set; }
    public required string OrderId { get; set; }
}

[Table("order", Schema = "accounting")]
internal class OrderEntity
{
    [Column("order_id")]
    public required string Id { get; set; }
}
"""
    consumer_cs = """using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;

namespace Accounting;

internal class DBContext : DbContext
{
    public DbSet<OrderEntity> Orders { get; set; }
    public DbSet<OrderItemEntity> OrderItems { get; set; }
    public DbSet<ShippingEntity> Shippings { get; set; }

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {
        optionsBuilder.UseNpgsql("Host=postgres").UseSnakeCaseNamingConvention();
    }
}

public class Consumer {
    private static readonly string TopicName = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? "orders";
    private readonly IConsumer<string, byte[]> _consumer;

    public Consumer() {
        _consumer.Subscribe(TopicName);
    }

    public void Handle(byte[] payload) {
        var order = OrderResult.Parser.ParseFrom(payload);
        using var dbContext = new DBContext();
        var dbOrder = new OrderEntity { Id = order.OrderId };
        dbContext.Orders.Add(dbOrder);
        foreach (var item in order.Items) {
            dbContext.OrderItems.Add(new OrderItemEntity {
                ItemCostCurrencyCode = item.Cost.CurrencyCode,
                ItemCostUnits = item.Cost.Units,
                ItemCostNanos = item.Cost.Nanos,
                ProductId = item.Item.ProductId,
                Quantity = item.Item.Quantity,
                OrderId = order.OrderId
            });
        }
        dbContext.Shippings.Add(new ShippingEntity {
            ShippingTrackingId = order.ShippingTrackingId,
            ShippingCostCurrencyCode = order.ShippingCost.CurrencyCode,
            ShippingCostUnits = order.ShippingCost.Units,
            ShippingCostNanos = order.ShippingCost.Nanos,
            StreetAddress = order.ShippingAddress.StreetAddress,
            City = order.ShippingAddress.City,
            State = order.ShippingAddress.State,
            Country = order.ShippingAddress.Country,
            ZipCode = order.ShippingAddress.ZipCode,
            OrderId = order.OrderId
        });
        dbContext.SaveChanges();
    }
}
"""
    lineage_yaml = """version: 1
repository: opentelemetry-demo
environment: otel-demo
owner: team-platform
services:
  - {name: accounting, path: src/accounting, language: csharp, extractors: [ef-core-orm]}
schemas:
  - {kind: protobuf, path: pb/demo.proto}
  - {kind: sql-ddl, path: src/postgresql/init.sql}
"""
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": lineage_yaml,
            "pb/demo.proto": demo_proto,
            "src/postgresql/init.sql": init_sql,
            "src/accounting/Entities.cs": entities_cs,
            "src/accounting/Consumer.cs": consumer_cs,
        },
        message="accounting orm fixture",
    )
    events = extract_unit_events(orm_ext, repo_dir, commit, ["src/accounting"], schemas=schemas)
    expected = {
        (normalize(e["from"]), normalize(e["to"]), e["class"], e["subtype"])
        for e in golden_graph["field_edges"]
        if e["evidence"]["path"] == "src/accounting/Consumer.cs"
    }
    assert len(expected) == 17

    observed = {
        (
            normalize(_edge_urn(ev["edge"]["from"], elem.get("from"))),
            normalize(_edge_urn(ev["edge"]["to"], elem.get("to"))),
            elem["class"],
            elem["subtype"],
        )
        for ev in events
        for elem in ev["edge"].get("elements", [])
    }
    precision, recall = compute_precision_recall(observed, expected)
    assert precision >= 0.95
    assert recall >= 0.95


def test_fa1_bi_exposure_and_model_assisted_schema_verifier(
    discovered_plugins,
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
):
    bi_ext = require_extractor(discovered_plugins, "bi-exposure", wp="WP-28", req="BL-3")
    model_ext = require_extractor(discovered_plugins, "model-assisted", wp="WP-29", req="BL-4")

    exposures_text = (fixtures_dir / "dbt/models/marts/exposures.yml").read_text(encoding="utf-8")
    bi_repo, bi_commit = e2e_git_repo(
        {
            ".lineage.yaml": (
                "version: 1\nrepository: lineage-collection-plan\nenvironment: otel-demo\n"
                "owner: team-finance-data\nprojects:\n  - {kind: dbt, path: dbt}\n"
            ),
            "dbt/models/marts/exposures.yml": exposures_text,
        },
        message="bi exposure fixture",
    )
    bi_events = extract_unit_events(bi_ext, bi_repo, bi_commit, ["dbt"], schemas=schemas)
    assert any(
        ev["edge"]["type"] == "READS"
        and ev["edge"]["to"]["namespace"] == "bi://finance"
        and ev["edge"]["to"]["name"] == "finance_orders_dashboard"
        for ev in bi_events
    )

    model_repo, model_commit = e2e_git_repo(
        {
            ".lineage.yaml": (
                "version: 1\nrepository: opentelemetry-demo\nenvironment: otel-demo\n"
                "owner: team-platform\nservices:\n"
                "  - {name: email, path: src/email, language: ruby, extractors: [model-assisted]}\n"
            ),
            "src/email/email_server.rb": "def send_order_confirmation(order_id, email); end\n",
        },
        message="ruby email service fixture",
    )
    model_events = extract_unit_events(
        model_ext, model_repo, model_commit, ["src/email"], schemas=schemas
    )
    assert model_events
    for ev in model_events:
        model_meta = ev["evidence"].get("model")
        assert isinstance(model_meta, dict)
        assert {"name", "promptVersion", "outputHash"}.issubset(model_meta)


# ============================================================================
# FA2: Wave 2 Runtime & OpenLineage Collectors (WP-26, 27)
# ============================================================================


def test_fa2_access_history_db_span_accounting_17_columns(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    mod = require_public_module("lineage.collectors.access_history", wp="WP-26", req="BL-3")
    capture_dir = e2e_runtime_env["capture_dir"]

    secret_order_id = "ORDER-LITERAL-SECRET-991"
    secret_zip = "90210-LITERAL-SECRET"
    sql_order = f"INSERT INTO accounting.\"order\" (order_id) VALUES ('{secret_order_id}')"
    sql_orderitem = (
        "INSERT INTO accounting.orderitem "
        "(item_cost_currency_code, item_cost_units, item_cost_nanos, product_id, quantity, order_id) "
        f"VALUES ('USD', 10, 500000000, 'OLJCESPC7Z', 2, '{secret_order_id}')"
    )
    sql_shipping = (
        "INSERT INTO accounting.shipping "
        "(shipping_tracking_id, shipping_cost_currency_code, shipping_cost_units, shipping_cost_nanos, "
        "street_address, city, state, country, zip_code, order_id) "
        f"VALUES ('TRK-9', 'USD', 5, 0, '123 Main', 'LA', 'CA', 'US', '{secret_zip}', '{secret_order_id}')"
    )
    traces_doc = {
        "resourceSpans": [
            {
                "resource": {"attributes": _otlp_attrs(service__name="accounting")},
                "scopeSpans": [
                    {
                        "spans": [
                            _otlp_span(
                                "t-acc",
                                f"s-{idx}",
                                3,
                                offset_ns=idx * 1_000_000,
                                attrs=_otlp_attrs(
                                    db__system__name="postgresql",
                                    db__user="astronomy_user",
                                    db__namespace="astronomy_db",
                                    db__query__text=stmt,
                                ),
                            )
                            for idx, stmt in enumerate((sql_order, sql_orderitem, sql_shipping), 1)
                        ]
                    }
                ],
            }
        ]
    }
    (capture_dir / "traces.jsonl").write_text(json.dumps(traces_doc) + "\n", encoding="utf-8")

    result = mod.collect_db_spans(capture_dir)
    assert len(result.events) == 3

    cols_by_table: dict[str, set[str]] = {}
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["evidence"]["source"] == "db_span"
        assert ev["evidence"]["weight"] == 0.9
        assert ev["evidence"]["runtime"] is True
        assert ev["edge"]["from"] == {"namespace": "svc://otel-demo", "name": "accounting"}
        assert ev["edge"]["type"] == "WRITES"
        cols_by_table[ev["edge"]["to"]["name"]] = set(ev["edge"].get("columns", []))

    assert cols_by_table["astronomy_db.accounting.order"] == {"order_id"}
    assert len(cols_by_table["astronomy_db.accounting.orderitem"]) == 6
    assert len(cols_by_table["astronomy_db.accounting.shipping"]) == 10
    assert sum(len(c) for c in cols_by_table.values()) == 17

    out_file = e2e_runtime_env["out_dir"] / "db-span-accounting.jsonl"
    out_file.write_text("\n".join(json.dumps(e) for e in result.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_file], [secret_order_id, secret_zip, "OLJCESPC7Z", "TRK-9"])


def test_fa2_access_history_db_span_product_catalog_8_columns(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    mod = require_public_module("lineage.collectors.access_history", wp="WP-26", req="BL-3")
    capture_dir = e2e_runtime_env["capture_dir"]
    sentinel = "OLJCESPC7Z_QUERY_LITERAL"
    query = (
        "SELECT id, name, description, picture, price_usd_currency_code, "
        "price_usd_units, price_usd_nanos, categories "
        f"FROM catalog.products WHERE id = '{sentinel}'"
    )
    traces_doc = {
        "resourceSpans": [
            {
                "resource": {"attributes": _otlp_attrs(service__name="product-catalog")},
                "scopeSpans": [
                    {
                        "spans": [
                            _otlp_span(
                                "t-cat",
                                "s-cat-1",
                                3,
                                attrs=_otlp_attrs(
                                    db__system__name="postgresql",
                                    db__user="astronomy_user",
                                    db__namespace="astronomy_db",
                                    db__query__text=query,
                                ),
                            )
                        ]
                    }
                ],
            }
        ]
    }
    (capture_dir / "traces.jsonl").write_text(json.dumps(traces_doc) + "\n", encoding="utf-8")

    result = mod.collect_db_spans(capture_dir)
    assert len(result.events) == 1
    ev = result.events[0]
    validate_schema(schemas, "envelope-v2", ev)
    assert ev["edge"]["from"] == {"namespace": "svc://otel-demo", "name": "product-catalog"}
    assert ev["edge"]["to"] == {
        "namespace": "postgres://astronomy-db",
        "name": "astronomy_db.catalog.products",
    }
    assert ev["edge"]["type"] == "READS"
    assert len(ev["edge"]["columns"]) == 8

    out_file = e2e_runtime_env["out_dir"] / "db-span-catalog.jsonl"
    out_file.write_text(json.dumps(ev) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_file], [sentinel])


def test_fa2_access_history_pg_stat_analytics_dbt_attribution(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    mod = require_public_module("lineage.collectors.access_history", wp="WP-26", req="BL-3")
    rows = [
        {
            "queryid": "q-dbt-1",
            "usename": "astronomy_user",
            "application_name": "dbt",
            "datname": "astronomy_db",
            "observed_at": "2026-11-27T14:30:12Z",
            "query": (
                "INSERT INTO analytics_marts.fct_order_value (order_id, item_count) "
                "SELECT order_id, SUM(quantity) FROM analytics_staging.stg_order_items "
                "WHERE currency_code = 'SECRET_CURRENCY_VAL' GROUP BY order_id"
            ),
        }
    ]
    result = mod.collect_pg_stat_statements(rows)
    assert result.events
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["evidence"]["source"] == "access_history"
        assert ev["evidence"]["weight"] == 0.95
        assert ev["evidence"]["runtime"] is True
        if ev["edge"]["type"] in {"READS", "WRITES"}:
            assert ev["edge"]["from"]["name"] == "analytics_dbt"
            assert "astronomy_user" not in json.dumps(ev)

    assert any(
        f.kind == "shared_login_hygiene" and f.login == "astronomy_user"
        for f in result.hygiene_findings
    )
    out_file = e2e_runtime_env["out_dir"] / "pg-stat-dbt.jsonl"
    out_file.write_text("\n".join(json.dumps(e) for e in result.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_file], ["SECRET_CURRENCY_VAL", "astronomy_user"])


def test_fa2_snowflake_access_history_adapter(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    mod = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    rows = [
        {
            "QUERY_ID": "01b2c3d4-sf-1",
            "QUERY_START_TIME": "2026-11-27T14:30:45Z",
            "USER_NAME": "SHARED_DBT_LOGIN",
            "QUERY_TAG": json.dumps({"app": "analytics_dbt"}),
            "QUERY_TEXT": (
                "INSERT INTO ANALYTICS.MARTS.FCT_ORDERS (ORDER_ID, COUNTRY) "
                "SELECT ORDER_ID, COUNTRY FROM ANALYTICS.STAGING.STG_SHIPPING "
                "WHERE COUNTRY = 'SECRET_SNOWFLAKE_LITERAL'"
            ),
            "DIRECT_OBJECTS_ACCESSED": json.dumps(
                [
                    {
                        "objectName": "ANALYTICS.STAGING.STG_SHIPPING",
                        "columns": [{"columnName": "ORDER_ID"}, {"columnName": "COUNTRY"}],
                    }
                ]
            ),
            "BASE_OBJECTS_ACCESSED": json.dumps([]),
            "OBJECTS_MODIFIED": json.dumps(
                [
                    {
                        "objectName": "ANALYTICS.MARTS.FCT_ORDERS",
                        "columns": [
                            {
                                "columnName": "ORDER_ID",
                                "directSources": [
                                    {"objectName": "ANALYTICS.STAGING.STG_SHIPPING", "columnName": "ORDER_ID"}
                                ],
                            },
                            {
                                "columnName": "COUNTRY",
                                "directSources": [
                                    {"objectName": "ANALYTICS.STAGING.STG_SHIPPING", "columnName": "COUNTRY"}
                                ],
                            },
                        ],
                    }
                ]
            ),
        }
    ]
    twin = mod.SnowflakeAccessHistoryTwin(rows)
    adapter = mod.SnowflakeAccessHistoryAdapter(account="acme-prod")
    result = adapter.collect(twin=twin)
    assert len(result.events) >= 3
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["evidence"]["source"] == "access_history"
        assert ev["evidence"]["weight"] == 0.95
        assert "SHARED_DBT_LOGIN" not in json.dumps(ev)

    out_file = e2e_runtime_env["out_dir"] / "snowflake-access.jsonl"
    out_file.write_text("\n".join(json.dumps(e) for e in result.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_file], ["SECRET_SNOWFLAKE_LITERAL", "SHARED_DBT_LOGIN"])


def test_fa2_databricks_lineage_adapter(
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    mod = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    twin = mod.DatabricksLineageTwin(
        {
            "table_lineage": [
                {
                    "statement_id": "dbx-stmt-1",
                    "event_time": "2026-11-27T14:32:10Z",
                    "entity_type": "JOB",
                    "entity_id": "job-42",
                    "created_by": "shared_creator@corp.example",
                    "source_table_full_name": "main.staging.stg_shipping",
                    "target_table_full_name": "main.marts.fct_orders",
                    "statement_text": "SELECT order_id FROM main.staging.stg_shipping WHERE state = 'SECRET_DBX_VAL'",
                }
            ],
            "column_lineage": [
                {
                    "statement_id": "dbx-stmt-1",
                    "event_time": "2026-11-27T14:32:10Z",
                    "entity_type": "JOB",
                    "entity_id": "job-42",
                    "created_by": "shared_creator@corp.example",
                    "source_table_full_name": "main.staging.stg_shipping",
                    "source_column_name": "order_id",
                    "target_table_full_name": "main.marts.fct_orders",
                    "target_column_name": "order_id",
                    "statement_text": "SELECT order_id FROM main.staging.stg_shipping WHERE state = 'SECRET_DBX_VAL'",
                }
            ],
        }
    )
    adapter = mod.DatabricksLineageAdapter(workspace="ws-prod")
    result = adapter.collect(twin=twin)
    assert len(result.events) == 3
    for ev in result.events:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["evidence"]["source"] == "access_history"
        assert ev["evidence"]["weight"] == 0.95
        assert "shared_creator" not in json.dumps(ev)

    out_file = e2e_runtime_env["out_dir"] / "databricks-access.jsonl"
    out_file.write_text("\n".join(json.dumps(e) for e in result.events) + "\n", encoding="utf-8")
    assert_zero_payload_sentinels([out_file], ["SECRET_DBX_VAL", "shared_creator@corp.example"])


def test_fa2_openlineage_column_lineage_lossless_roundtrip(
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
):
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-4")
    ol_dir = fixtures_dir.parent / "openlineage"
    feast_event = json.loads((ol_dir / "feast_materialization.json").read_text(encoding="utf-8"))

    collector = ol.OpenLineageCollector(rollup_minute=False)
    collector.ingest_event(feast_event)
    v2_events = collector.flush()
    assert len(v2_events) == 1
    validate_schema(schemas, "envelope-v2", v2_events[0])
    assert v2_events[0]["evidence"]["source"] == "openlineage"
    assert v2_events[0]["evidence"]["weight"] == 0.95
    assert v2_events[0]["evidence"]["runtime"] is True

    reemitted = ol.emit_run_event(v2_events)
    assert ol.edge_tuples(reemitted) == ol.edge_tuples(feast_event)


# ============================================================================
# FA3: Wave 3 Incremental Invalidation & Impact Overlay (WP-30, 31)
# ============================================================================


def test_fa3_incremental_unchanged_unit_skip_in1(
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_git_repo,
    tmp_path: Path,
):
    inv = _require_any_module(
        ("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-1"
    )
    dbt_yaml = (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    repo_dir, commit = e2e_git_repo(
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_orders.sql": "select order_id from orders\n",
        },
        message="initial commit",
    )
    plan_fn = getattr(inv, "plan_invalidation", None) or getattr(inv, "select_units_to_extract", None)
    assert callable(plan_fn)
    state_dir = tmp_path / "inv-state"
    first = plan_fn(repo_dir, commit, state_dir=state_dir)
    second = plan_fn(repo_dir, commit, state_dir=state_dir)
    assert len(first) >= 1
    assert len(second) == 0


def test_fa3_c1_exact_unit_reextraction_count(
    fixtures_dir: Path,
    e2e_git_repo,
    tmp_path: Path,
):
    inv = _require_any_module(
        ("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-1"
    )
    onboarding = (fixtures_dir / "onboarding/opentelemetry-demo.lineage.yaml").read_text(
        encoding="utf-8"
    )
    repo_dir, base_sha = e2e_git_repo(
        {
            ".lineage.yaml": onboarding,
            "pb/demo.proto": "syntax = \"proto3\";\nmessage Address { int32 zip_code = 5; }\n",
            "src/checkout/main.go": "package checkout\n// uses Address.zip_code\n",
            "src/ad/Main.java": "class Main {}\n",
        },
        message="base 3.1.0",
    )
    plan_fn = getattr(inv, "plan_invalidation", None) or getattr(inv, "select_units_to_extract", None)
    state_dir = tmp_path / "c1-inv"
    _ = plan_fn(repo_dir, base_sha, state_dir=state_dir)

    _repo, c1_sha = e2e_git_repo(
        {"pb/demo.proto": "syntax = \"proto3\";\nmessage Address { string zip_code = 5; }\n"},
        repo_dir=repo_dir,
        message="C1 retype zip_code",
    )
    to_extract = plan_fn(repo_dir, c1_sha, base_commit=base_sha, state_dir=state_dir)
    extracted_paths = {getattr(u, "path", str(u)) for u in to_extract}
    assert any("pb/demo.proto" in p for p in extracted_paths)
    assert not any("src/ad" in p for p in extracted_paths)


def test_fa3_accounting_shipping_ddl_to_stg_shipping_select_star_fanout(
    fixtures_dir: Path,
    e2e_git_repo,
    tmp_path: Path,
):
    inv = _require_any_module(
        ("lineage.invalidate", "lineage.core.invalidate"), wp="WP-30", req="IN-3"
    )
    dbt_yaml = (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(encoding="utf-8")
    stg_shipping_sql = (fixtures_dir / "dbt/models/staging/stg_shipping.sql").read_text(
        encoding="utf-8"
    )
    sources_yml = (fixtures_dir / "dbt/models/staging/sources.yml").read_text(encoding="utf-8")
    repo_dir, base_sha = e2e_git_repo(
        {
            ".lineage.yaml": dbt_yaml,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_shipping.sql": stg_shipping_sql,
            "fixtures/otel-demo-3.1.0/dbt/models/staging/sources.yml": sources_yml,
            "src/postgresql/init.sql": "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT);\n",
        },
        message="before ddl add",
    )
    _repo, head_sha = e2e_git_repo(
        {
            "src/postgresql/init.sql": (
                "CREATE TABLE accounting.shipping (order_id TEXT, zip_code TEXT, delivery_window TEXT);\n"
            )
        },
        repo_dir=repo_dir,
        message="add delivery_window column",
    )
    fanout_fn = getattr(inv, "invalidate_on_schema_change", None) or getattr(
        inv, "plan_invalidation", None
    )
    assert callable(fanout_fn)
    affected = fanout_fn(
        repo_dir,
        head_sha,
        base_commit=base_sha,
        schema_urn="postgres://astronomy-db/astronomy_db.accounting.shipping",
        state_dir=tmp_path / "ddl-state",
    )
    assert any("stg_shipping" in str(item) for item in affected)


def test_fa3_proposed_pr_overlay_isolation_in7(query_api_probe: ApiProbe):
    impact_svc = _require_any_module(
        ("lineage.services.impact", "lineage.impact"), wp="WP-31", req="IN-7"
    )
    assert impact_svc is not None
    status, overlay_body = query_api_probe.get(
        "/impact",
        params={
            "urn": "kafka://otel-demo/orders#shipping_tracking_id",
            "repository": "opentelemetry-demo",
            "pr": 42,
        },
        wp="WP-31",
        req="IN-7",
    )
    assert status == 200
    assert overlay_body["overlay"] == {"repository": "opentelemetry-demo", "pr": 42}


def test_fa3_impact_for_pr_c1_readers_value_vs_row_set(
    change_replay: dict[str, Any],
    query_api_probe: ApiProbe,
):
    c1 = next(c for c in change_replay["changes"] if c["id"] == "C1")
    status, body = query_api_probe.get(
        "/impact",
        params={
            "urn": "kafka://otel-demo/orders#shipping_address.zip_code",
            "repository": "opentelemetry-demo",
            "pr": 1,
        },
        wp="WP-31",
        req="IA-4",
    )
    assert status == 200
    downstream_urns = {item["target"]["urn"] for item in body["downstream"]}
    for expected_reader in c1["expected_readers"]:
        assert expected_reader in downstream_urns
    impacts = {item.get("impact") for item in body["downstream"] if "impact" in item}
    assert impacts.issubset({"value", "row_set"})


def test_fa3_pre_pr_hypothetical_impact_retyped_ia9(
    change_replay: dict[str, Any],
    query_api_probe: ApiProbe,
):
    c11 = next(c for c in change_replay["changes"] if c["id"] == "C11")
    status, body = query_api_probe.get(
        "/impact",
        params={
            "urn": "kafka://otel-demo/orders#items[].item.quantity",
            "change": "retyped",
        },
        wp="WP-31",
        req="IA-9",
    )
    assert status == 200
    assert body.get("overlay") is None
    downstream_urns = {item["target"]["urn"] for item in body["downstream"]}
    for expected_reader in c11["expected_readers"]:
        assert expected_reader in downstream_urns


# ============================================================================
# FA4: Wave 3 Change Classifier, PR Bot & Contract Gate (WP-32, 33, 34)
# ============================================================================


def test_fa4_change_classifier_c1_retyped_breaking():
    clf = _require_any_module(
        ("lineage.services.classify", "lineage.classify"), wp="WP-32", req="IA-2"
    )
    classify_fn = getattr(clf, "classify_change", None) or getattr(clf, "classify", None)
    assert callable(classify_fn)
    result = classify_fn(
        {
            "element": "kafka://otel-demo/orders#shipping_address.zip_code",
            "kind": "retyped",
            "from": "int32",
            "to": "string",
            "format_kind": "protobuf",
        }
    )
    assert result["kind"] == "retyped"
    assert result["class"] == "breaking"


def test_fa4_change_classifier_c2_package_rename_wire_compatible():
    clf = _require_any_module(
        ("lineage.services.classify", "lineage.classify"), wp="WP-32", req="IA-3"
    )
    classify_fn = getattr(clf, "classify_change", None) or getattr(clf, "classify", None)
    assert callable(classify_fn)
    result = classify_fn(
        {
            "element": "kafka://otel-demo/orders",
            "kind": "package_renamed",
            "from": "hipstershop",
            "to": "oteldemo",
            "wire_compatible": True,
        }
    )
    assert result["class"] in {"potentially_breaking", "non_breaking"}
    assert result.get("wire_compatible", True) is True


def test_fa4_change_classifier_c8_formatting_non_breaking():
    clf = _require_any_module(
        ("lineage.services.classify", "lineage.classify"), wp="WP-32", req="IA-3"
    )
    classify_fn = getattr(clf, "classify_change", None) or getattr(clf, "classify", None)
    assert callable(classify_fn)
    same_hash = "sha256:" + ("a" * 64)
    result = classify_fn(
        {
            "kind": "sql_modified",
            "element": "postgres://astronomy-db/astronomy_db.analytics_marts.fct_order_value",
            "from": same_hash,
            "to": same_hash,
            "old_expr": "SUM(quantity)",
            "new_expr": "  sum( quantity )  ",
        }
    )
    assert result["class"] == "non_breaking"


def test_fa4_pr_bot_warn_comment_posting_wp33(tmp_path: Path):
    pr_bot = _require_any_module(
        ("lineage.services.pr_bot", "lineage.pr_bot"), wp="WP-33", req="IA-8"
    )
    render_or_post = getattr(pr_bot, "post_impact_comment", None) or getattr(
        pr_bot, "format_impact_comment", None
    )
    assert callable(render_or_post)
    report = {
        "as_of": "2026-11-27T12:00:00Z",
        "overlay": {"repository": "opentelemetry-demo", "pr": 2},
        "changes": [
            {
                "element": "kafka://otel-demo/orders",
                "kind": "renamed",
                "from": "hipstershop",
                "to": "oteldemo",
                "class": "potentially_breaking",
            }
        ],
        "downstream": [],
        "gate": {"mode": "warn", "result": "warn", "reasons": ["C2 package rename"]},
    }
    res = render_or_post(pr=2, impact_report=report, out_dir=tmp_path)
    assert res is not None


def test_fa4_odcs_contract_gate_c1_block_and_c13_pass(fixtures_dir: Path):
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IA-5")
    eval_fn = getattr(gate, "evaluate_gate", None) or getattr(gate, "check_contracts", None)
    assert callable(eval_fn)
    orders_contract = yaml.safe_load(
        (fixtures_dir / "contracts/orders.contract.yaml").read_text(encoding="utf-8")
    )
    c1_gate = eval_fn(
        contracts=[orders_contract],
        changes=[
            {
                "element": "kafka://otel-demo/orders#shipping_address.zip_code",
                "kind": "retyped",
                "from": "int32",
                "to": "string",
                "class": "breaking",
            }
        ],
        downstream=[
            {
                "hop": 1,
                "target": {"urn": "svc://otel-demo/accounting", "owner": "team-finance-data", "tier": 1},
                "via": {
                    "from": "kafka://otel-demo/orders#shipping_address.zip_code",
                    "to": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
                    "type": "DERIVES",
                    "state": "confirmed",
                    "confidence": 0.95,
                },
            }
        ],
        version_bumped=False,
        sign_offs=(),
    )
    assert c1_gate["result"] in {"fail", "block"}

    c13_gate = eval_fn(
        contracts=[orders_contract],
        changes=[
            {
                "element": "kafka://otel-demo/orders#promo_code",
                "kind": "added",
                "from": None,
                "to": "string",
                "class": "non_breaking",
            }
        ],
        downstream=[],
        version_bumped=False,
        sign_offs=(),
    )
    assert c13_gate["result"] == "pass"


def test_fa4_must_not_flow_rules_enforcement_active_and_latent(golden_graph: dict[str, Any]):
    gate = _require_any_module(("lineage.services.gate", "lineage.gate"), wp="WP-34", req="IA-5")
    mnf_fn = getattr(gate, "check_must_not_flow", None) or getattr(gate, "evaluate_must_not_flow", None)
    assert callable(mnf_fn)
    res = mnf_fn(golden_graph, golden_graph["must_not_flow"])
    assert res["active_violations"] == []
    assert len(res["latent_paths"]) >= 1
    assert any("emitRawPii" in str(p) for p in res["latent_paths"])


# ============================================================================
# FA5: Wave 4 Check Runner, Assertions & Timeline (WP-39, 40, 41)
# ============================================================================


def test_fa5_check_runner_evaluates_checks_yaml_to_quality_assertion(
    fixtures_dir: Path,
    checks_config: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
):
    chk = _require_any_module(
        ("lineage.checks", "lineage.collectors.checks"), wp="WP-39", req="IR-1"
    )
    eval_fn = getattr(chk, "evaluate_checks", None) or getattr(chk, "run_checks", None)
    assert callable(eval_fn)
    checks_run = json.loads(
        (fixtures_dir / "capture-2026-11-27/checks-run.json").read_text(encoding="utf-8")
    )
    results = eval_fn(checks_config, checks_run)
    assert results
    for assertion_event in results:
        validate_schema(schemas, "envelope-v2", assertion_event)
        assert assertion_event["eventType"] == "QUALITY_ASSERTION"
    assert any(ev["assertion"]["result"] == "fail" for ev in results)


def test_fa5_check_runner_zero_baseline_false_alarms(
    checks_config: dict[str, Any],
    schemas: dict[str, Draft202012Validator],
):
    chk = _require_any_module(
        ("lineage.checks", "lineage.collectors.checks"), wp="WP-39", req="IR-1"
    )
    eval_fn = getattr(chk, "evaluate_checks", None) or getattr(chk, "run_checks", None)
    assert callable(eval_fn)
    healthy_metrics = {
        "window": {"start": "2026-11-27T14:13:00Z", "end": "2026-11-27T14:15:00Z"},
        "metrics": {
            "orders-rate": {"rate_ratio": 1.0, "events": 30},
            "fraud-detection-lag": {"value": 0.0},
            "accounting-order-rate": {"rate_ratio": 1.0, "events": 30},
            "checkout-errors": {"error_share": 0.0},
            "product-catalog-latency": {"p95_ms": 120.0},
            "checkout-latency": {"p95_ms": 250.0},
            "accounting-lag": {"value": 0.0},
        },
    }
    results = eval_fn(checks_config, healthy_metrics)
    assert results
    for ev in results:
        validate_schema(schemas, "envelope-v2", ev)
        assert ev["assertion"]["result"] == "pass"


def test_fa5_assertion_attachment_to_target_nodes_wp40(repo_root: Path):
    mod = _require_any_module(
        ("lineage.assertions", "lineage.core.assertions"), wp="WP-40", req="IR-3"
    )
    ingest_fn = getattr(mod, "AssertionStore", None) or getattr(mod, "ingest_assertions", None)
    assert ingest_fn is not None
    check_ev = json.loads(
        (repo_root / "factory/specs/evidence/examples/check-result.json").read_text(
            encoding="utf-8"
        )
    )
    store = ingest_fn(known_nodes={"kafka://otel-demo/orders", "svc://otel-demo/fraud-detection"})
    store.ingest(check_ev)
    attached = store.for_node("kafka://otel-demo/orders")
    assert len(attached) == 1
    assert attached[0]["check"] == "fraud-detection-lag"


def test_fa5_assertion_unknown_node_queued_never_dropped(repo_root: Path):
    mod = _require_any_module(
        ("lineage.assertions", "lineage.core.assertions"), wp="WP-40", req="IR-1"
    )
    store_cls = getattr(mod, "AssertionStore", None)
    assert store_cls is not None
    check_ev = json.loads(
        (repo_root / "factory/specs/evidence/examples/check-result.json").read_text(
            encoding="utf-8"
        )
    )
    store = store_cls(known_nodes=set())
    store.ingest(check_ev)
    assert len(store.pending_unknown()) == 1
    assert store.queued_count("kafka://otel-demo/orders") == 1
    store.register_node("kafka://otel-demo/orders")
    assert len(store.pending_unknown()) == 0
    assert store.queued_count("kafka://otel-demo/orders") == 0
    assert len(store.for_node("kafka://otel-demo/orders")) == 1


def test_fa5_timeline_flag_joins_via_configures_without_flagd_span(
    fixtures_dir: Path,
    golden_graph: dict[str, Any],
):
    tl = _require_any_module(
        ("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-2"
    )
    timeline_cls = getattr(tl, "ChangeTimeline", None)
    assert timeline_cls is not None
    lines = (fixtures_dir / "capture-2026-11-27/change-events.jsonl").read_text(
        encoding="utf-8"
    ).splitlines()
    events = [json.loads(line) for line in lines if line.strip()]
    timeline = timeline_cls(flag_edges=golden_graph["flag_edges"])
    for ev in events:
        timeline.ingest(ev)
    joined = timeline.events_for_service(
        "svc://otel-demo/payment",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:35:00Z",
    )
    assert any("paymentFailure" in str(item) for item in joined)


def test_fa5_timeline_lock_table_access_exclusive_db_span_ingestion(
    schemas: dict[str, Draft202012Validator],
):
    tl = _require_any_module(
        ("lineage.timeline", "lineage.core.timeline"), wp="WP-41", req="IR-2"
    )
    extract_fn = getattr(tl, "extract_db_lock_change_event", None) or getattr(
        tl, "ingest_db_span", None
    )
    assert callable(extract_fn)
    lock_span = _otlp_span(
        "t-lock",
        "s-lock",
        3,
        attrs=_otlp_attrs(
            db__system__name="postgresql",
            db__namespace="astronomy_db",
            db__query__text="LOCK TABLE catalog.products IN ACCESS EXCLUSIVE MODE",
        ),
    )
    change_ev = extract_fn(lock_span)
    validate_schema(schemas, "envelope-v2", change_ev)
    assert change_ev["eventType"] == "CHANGE_EVENT"
    assert "catalog.products" in change_ev["change"]["subject"]


# ============================================================================
# FA6: Wave 4 RCA Ranker, Remediation & MTTx (WP-42, 43, 44)
# ============================================================================


def test_fa6_bitemporal_window_walk_includes_closed_edges_ir2():
    rca = _require_any_module(("lineage.services.rca", "lineage.rca"), wp="WP-42", req="IR-2")
    walk_fn = getattr(rca, "walk_incident_window", None)
    assert callable(walk_fn)
    graph = BitemporalGraph()
    graph.apply_transition(
        "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.public.shipping",
        state="confirmed",
        confidence=0.9,
        valid_from="2026-11-27T12:00:00Z",
        valid_to="2026-11-27T14:30:00Z",
        recorded_at="2026-11-27T12:00:00Z",
    )
    graph.apply_transition(
        "svc://otel-demo/accounting | WRITES | postgres://astronomy-db/astronomy_db.accounting.shipping",
        state="confirmed",
        confidence=0.9,
        valid_from="2026-11-27T14:30:00Z",
        valid_to=None,
        recorded_at="2026-11-27T14:30:00Z",
    )
    walked = walk_fn(
        graph=graph,
        start_urn="postgres://astronomy-db/astronomy_db.public.shipping",
        window_from="2026-11-27T14:20:00Z",
        window_to="2026-11-27T14:40:00Z",
    )
    assert {"path", "nodes", "gaps"}.issubset(walked)
    assert any("public.shipping" in str(edge) for edge in walked["path"])


def test_fa6_first_failing_callee_detection_ir3(
    incident_scenarios: dict[str, Any],
    query_api_probe: ApiProbe,
):
    _ = next(i for i in incident_scenarios["incidents"] if i["id"] == "I1")
    status, body = query_api_probe.get(
        "/upstream",
        params={
            "urn": "postgres://astronomy-db/astronomy_db.accounting.\"order\"",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:27:00Z",
        },
        wp="WP-42",
        req="IR-3",
    )
    assert status == 200
    assert body["first_failing"] == "svc://otel-demo/payment"


def test_fa6_deterministic_4_term_ir4_score_and_terms_display(params: dict[str, Any]):
    rca = _require_any_module(("lineage.services.rca", "lineage.rca"), wp="WP-42", req="IR-4")
    rank_fn = getattr(rca, "rank_candidates", None)
    assert callable(rank_fn)
    inputs = {
        "first_failing": "svc://otel-demo/payment",
        "failure_time": "2026-11-27T14:26:56Z",
        "path_nodes": ["svc://otel-demo/checkout", "svc://otel-demo/payment"],
        "changes": [
            {
                "id": "chg-1",
                "subject": "flag://otel-demo/paymentFailure",
                "target_service": "svc://otel-demo/payment",
                "at": "2026-11-27T14:24:55Z",
                "away_from_default": True,
                "failing_call_share": 0.5,
            },
            {
                "id": "chg-2",
                "subject": "flag://otel-demo/emitRawPii",
                "target_service": "svc://otel-demo/checkout",
                "at": "2026-11-27T14:22:19Z",
                "away_from_default": True,
                "failing_call_share": 0.0,
            },
        ],
        "failing_calls_by_node": {"svc://otel-demo/payment": 0.5, "svc://otel-demo/checkout": 0.0},
    }
    runs = [rank_fn(**inputs) for _ in range(3)]
    assert runs[0] == runs[1] == runs[2]
    top = runs[0][0]
    assert {"change", "score", "terms", "path", "gaps"}.issubset(top)
    assert top["change"]["subject"] == "flag://otel-demo/paymentFailure"
    assert set(top["terms"]) == {"lineage", "time", "direction", "failing_calls"}
    assert "formula" in params["detect_resolve"]["score"]


def test_fa6_blast_radius_affected_vs_not_yet_affected_split(
    fixtures_dir: Path,
    golden_dbt: dict[str, Any],
):
    rem = _require_any_module(
        ("lineage.services.remediate", "lineage.remediate"), wp="WP-43", req="IR-6"
    )
    blast_fn = getattr(rem, "compute_blast_radius", None)
    assert callable(blast_fn)
    runs_i1 = json.loads((fixtures_dir / "dbt/runs-incident-I1.json").read_text(encoding="utf-8"))
    result = blast_fn(
        failure_time=runs_i1["failure_time"],
        runs=runs_i1["runs"],
        downstream_datasets=golden_dbt["datasets"],
    )
    assert set(result["affected"]) == set(runs_i1["expected_blast_radius"]["affected"])
    assert set(result["not_yet_affected"]) == set(
        runs_i1["expected_blast_radius"]["not_yet_affected"]
    )


def test_fa6_topological_remediation_plan_and_orders_mart_circuit_breaker(
    fixtures_dir: Path,
    catalog: dict[str, Any],
    golden_dbt: dict[str, Any],
):
    rem = _require_any_module(
        ("lineage.services.remediate", "lineage.remediate"), wp="WP-43", req="IR-7"
    )
    plan_fn = getattr(rem, "build_remediation_plan", None)
    breaker_cls = getattr(rem, "CircuitBreaker", None)
    assert callable(plan_fn) and breaker_cls is not None

    jobs_cfg = yaml.safe_load((fixtures_dir / "dbt/jobs.yml").read_text(encoding="utf-8"))
    plan = plan_fn(
        cause_urn="flag://otel-demo/paymentFailure",
        downstream=golden_dbt["datasets"],
        catalog=catalog,
    )
    steps = plan["steps"] if isinstance(plan, dict) else plan
    assert len(steps) >= 4
    assert all(step.get("owner") for step in steps)

    breaker = breaker_cls(jobs_cfg["jobs"])
    decision = breaker.evaluate(failing_nodes={"kafka://otel-demo/orders"})
    assert "orders_mart" in decision["paused_jobs"]
    assert "finance_dashboard_refresh" in decision["not_paused"]
    with pytest.raises((PermissionError, ValueError)):
        breaker.resume("orders_mart", actor=None, is_human=False)


def test_fa6_four_timestamp_mttd_mttr_and_baseline_comparison_ir9(
    incident_scenarios: dict[str, Any],
):
    mttx = _require_any_module(("lineage.services.mttx", "lineage.mttx"), wp="WP-44", req="IR-9")
    rec_cls = getattr(mttx, "MttxRecorder", None)
    assert rec_cls is not None
    i1 = next(i for i in incident_scenarios["incidents"] if i["id"] == "I1")
    recorder = rec_cls()
    record = recorder.record(
        incident_id=i1["id"],
        change_event={
            "kind": "flag_change",
            "subject": "flag://otel-demo/paymentFailure",
            "at": "2026-11-27T14:24:55Z",
        },
        alert_fired_at="2026-11-27T14:26:56Z",
        cause_identified_at="2026-11-27T14:27:45Z",
        remediation_completed_at="2026-11-27T14:30:09Z",
    )
    assert {
        "bad_data_landed_at",
        "alert_fired_at",
        "cause_identified_at",
        "remediation_completed_at",
    }.issubset(record)
    assert record["bad_data_landed_at"] == "2026-11-27T14:24:55Z"
    comparison = recorder.compare_with_baseline(
        with_lineage=[record],
        without_lineage=[
            {
                "incident_id": "I1",
                "bad_data_landed_at": "2026-11-27T14:24:55Z",
                "alert_fired_at": "2026-11-27T14:35:00Z",
                "cause_identified_at": "2026-11-27T14:55:00Z",
                "remediation_completed_at": "2026-11-27T15:10:00Z",
            }
        ],
    )
    assert comparison["incidents"][0]["incident_id"] == "I1"


# ============================================================================
# FA7: Wave 5 Catalog Projections & Read API / Tools (WP-50, 51)
# ============================================================================


def test_fa7_projection_lineage_changes_v1_v2_to_snowflake_horizon(repo_root: Path):
    proj = _require_any_module(
        ("lineage.projections", "lineage.projections.snowflake"), wp="WP-50", req="XC-4"
    )
    horizon_fn = getattr(proj, "project_to_snowflake_horizon", None)
    generic_fn = getattr(proj, "project", None)
    assert callable(horizon_fn) or callable(generic_fn)
    v1_change = json.loads(
        (repo_root / "factory/specs/changes/example-condition-activated.json").read_text(
            encoding="utf-8"
        )
    )
    v2_change = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T14:30:00Z",
        "edgeKey": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
        "edge": {
            "from": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
            "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
            "type": "DERIVES",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
        "change": "opened",
        "current": {
            "state": "confirmed",
            "confidence": 0.95,
            "validFrom": "2026-11-27T14:30:00Z",
            "validTo": None,
            "sources": ["openlineage"],
            "expressionHashes": [],
        },
        "causes": [{"kind": "evidence", "ref": "openlineage://dbt/runs/1"}],
    }
    if callable(horizon_fn):
        projected = horizon_fn([v1_change, v2_change])
    else:
        assert callable(generic_fn)
        projected = generic_fn([v1_change, v2_change], target="snowflake_horizon")
    assert projected


def test_fa7_projection_lineage_changes_to_databricks_unity_catalog():
    proj = _require_any_module(
        ("lineage.projections", "lineage.projections.databricks"), wp="WP-50", req="XC-4"
    )
    unity_fn = getattr(proj, "project_to_unity_catalog", None)
    generic_fn = getattr(proj, "project", None)
    assert callable(unity_fn) or callable(generic_fn)
    v2_change = {
        "schemaVersion": "2",
        "eventType": "EDGE_CHANGE",
        "recordedAt": "2026-11-27T14:30:00Z",
        "edgeKey": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code | DERIVES | postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
        "edge": {
            "from": "postgres://astronomy-db/astronomy_db.accounting.shipping#zip_code",
            "to": "postgres://astronomy-db/astronomy_db.analytics_staging.stg_shipping#zip_code",
            "type": "DERIVES",
            "class": "DIRECT",
            "subtype": "IDENTITY",
        },
        "change": "opened",
        "current": {
            "state": "verified",
            "confidence": 1.0,
            "validFrom": "2026-11-27T14:30:00Z",
            "validTo": None,
            "sources": ["owner"],
            "expressionHashes": [],
        },
        "causes": [{"kind": "owner_action", "ref": "owner://team-finance-data/1"}],
    }
    if callable(unity_fn):
        projected = unity_fn([v2_change])
    else:
        assert callable(generic_fn)
        projected = generic_fn([v2_change], target="unity_catalog")
    assert projected


def test_fa7_openapi_get_impact_and_upstream(query_api_probe: ApiProbe):
    s1, impact = query_api_probe.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        wp="WP-51",
        req="IA-4",
    )
    assert s1 == 200
    assert "downstream" in impact

    s2, upstream = query_api_probe.get(
        "/upstream",
        params={
            "urn": "svc://otel-demo/checkout",
            "window_from": "2026-11-27T14:20:00Z",
            "window_to": "2026-11-27T14:30:00Z",
        },
        wp="WP-51",
        req="IR-2",
    )
    assert s2 == 200
    assert "candidates" in upstream


def test_fa7_openapi_get_diff_c3_c4_c5_c7(
    change_replay: dict[str, Any],
    query_api_probe: ApiProbe,
):
    c4 = next(c for c in change_replay["changes"] if c["id"] == "C4")
    status, diff_body = query_api_probe.get(
        "/diff",
        params={"from": "dedc017", "to": c4["commit"]},
        wp="WP-51",
        req="IN-6",
    )
    assert status == 200
    assert {"from", "to", "added", "removed", "changed"}.issubset(diff_body)


def test_fa7_openapi_get_explain_rawref_archive_traceability_xc2(query_api_probe: ApiProbe):
    edge_key = (
        "api://otel-demo/checkout/PlaceOrder/request#address.zip_code | DERIVES | "
        "kafka://otel-demo/orders#shipping_address.zip_code"
    )
    status, body = query_api_probe.get(
        "/explain",
        params={"edge": edge_key},
        wp="WP-51",
        req="XC-2",
    )
    assert status == 200
    assert body["evidence"]
    for rec in body["evidence"]:
        assert rec["rawRef"]
        assert SEMVER_PRODUCER_RE.match(rec["producer"])


def test_fa7_mcp_agent_tool_server_parity_ia9(openapi_spec: dict[str, Any]):
    mod = _require_any_module(
        ("lineage.services.mcp", "lineage.services.tools", "lineage.services.api"),
        wp="WP-51",
        req="IA-9",
    )
    tool_lister = getattr(mod, "list_tools", None) or getattr(mod, "MCP_TOOLS", None)
    if tool_lister is None:
        raise ContractNotImplementedError(
            "[WP-51 / IA-9] Public boundary missing or unimplemented: MCP agent tool server list_tools/MCP_TOOLS"
        )
    tools = tool_lister() if callable(tool_lister) else tool_lister
    tool_names = {t["name"] if isinstance(t, dict) else getattr(t, "name", str(t)) for t in tools}
    expected_ops = {
        op["operationId"]
        for path_item in openapi_spec["paths"].values()
        for op in path_item.values()
        if isinstance(op, dict) and "operationId" in op
    }
    assert expected_ops.issubset(tool_names)


# ============================================================================
# FA8: Wave 5 Terraform Infra & Operations (WP-52, 53)
# ============================================================================


def test_fa8_infra_terraform_modules_exist_for_all_platform_stores(repo_root: Path):
    infra_dir = repo_root / "infra"
    expected_modules = (
        "neptune",
        "msk",
        "aurora",
        "archive_s3_iceberg",
        "kms",
        "eks_irsa",
        "bedrock_egress",
        "vpc",
        "opensearch",
    )
    for mod_name in expected_modules:
        mod_dir = infra_dir / "modules/platform" / mod_name
        assert (mod_dir / "main.tf").is_file(), f"Missing Terraform module {mod_name}/main.tf"
    assert (infra_dir / "modules/producer_onboarding/main.tf").is_file()
    assert (infra_dir / "envs/platform/main.tf").is_file()
    assert (infra_dir / "envs/producer/main.tf").is_file()

    msk_tf = (infra_dir / "modules/platform/msk/main.tf").read_text(encoding="utf-8")
    for topic in ("lineage.evidence", "lineage.unit-snapshots", "lineage.changes"):
        assert topic in msk_tf


def test_fa8_kms_cmk_encryption_and_least_privilege_iam_zero_findings(
    repo_root: Path,
    tmp_path: Path,
):
    infra_dir = repo_root / "infra"
    proc = run_cli([sys.executable, str(infra_dir / "policy_check.py"), str(infra_dir)])
    assert proc.returncode == 0, proc.stderr
    assert "Policy checks: 0 findings" in proc.stdout

    kms_tf = (infra_dir / "modules/platform/kms/main.tf").read_text(encoding="utf-8")
    assert "enable_key_rotation" in kms_tf

    bad_tf_dir = tmp_path / "bad_tf"
    bad_tf_dir.mkdir()
    (bad_tf_dir / "bad.tf").write_text(
        'resource "aws_iam_access_key" "forbidden" {\n  user = "agent"\n}\n',
        encoding="utf-8",
    )
    bad_proc = run_cli([sys.executable, str(infra_dir / "policy_check.py"), str(bad_tf_dir)])
    assert bad_proc.returncode == 1
    assert "aws_iam_access_key" in bad_proc.stderr


def test_fa8_zero_agent_prod_credentials_and_human_approval_ledger(
    repo_root: Path,
    tmp_path: Path,
):
    infra_dir = repo_root / "infra"
    proc = run_cli([sys.executable, str(infra_dir / "approvals/validate_approvals.py")])
    assert proc.returncode == 0, proc.stderr
    assert "approvals valid: 0 errors" in proc.stdout

    sample = json.loads(
        (infra_dir / "approvals/records/example-platform-dev-initial.json").read_text(
            encoding="utf-8"
        )
    )
    bad_record_path = tmp_path / "bad-agent-approval.json"
    bad_record_path.write_text(
        json.dumps(dict(sample, approver_name="codex-agent", approver_email="bot@example.com")),
        encoding="utf-8",
    )
    bad_proc = run_cli(
        [
            sys.executable,
            str(infra_dir / "approvals/validate_approvals.py"),
            "--record",
            str(bad_record_path),
        ]
    )
    assert bad_proc.returncode == 1


def test_fa8_ops_dashboards_and_slo_panels_aligned_with_parameters(
    repo_root: Path,
    params: dict[str, Any],
):
    dash_dir = repo_root / "ops/dashboards"
    expected_dashboards = (
        "platform-health.json",
        "slo-freshness-pr-rca.json",
        "weekly-accuracy.json",
        "fail-open-and-extractors.json",
    )
    for fname in expected_dashboards:
        doc = json.loads((dash_dir / fname).read_text(encoding="utf-8"))
        assert doc["panels"], f"Dashboard {fname} has no panels"

    slo_dash = json.loads((dash_dir / "slo-freshness-pr-rca.json").read_text(encoding="utf-8"))
    assert slo_dash["slos"]["freshness_p95_minutes"] == params["incremental"]["freshness_p95_minutes"]
    assert slo_dash["slos"]["pr_report_p95_minutes"] == params["impact"]["pr_report_p95_minutes"]
    assert (
        slo_dash["slos"]["alert_enrichment_p95_minutes"]
        == params["detect_resolve"]["alert_enrichment_p95_minutes"]
    )


def test_fa8_ops_alarms_validated_and_linked_to_runbooks(repo_root: Path):
    ops_dir = repo_root / "ops"
    alarms_schema = json.loads((ops_dir / "alarms/schema.json").read_text(encoding="utf-8"))
    alarms_doc = yaml.safe_load((ops_dir / "alarms/alarms.yaml").read_text(encoding="utf-8"))
    runbooks_schema = json.loads((ops_dir / "runbooks/schema.json").read_text(encoding="utf-8"))
    runbooks_doc = yaml.safe_load((ops_dir / "runbooks/runbooks.yaml").read_text(encoding="utf-8"))

    Draft202012Validator(alarms_schema).validate(alarms_doc)
    Draft202012Validator(runbooks_schema).validate(runbooks_doc)

    steps_by_rb = {
        rb["id"]: {s["step_id"] for s in rb["steps"]}
        for rb in runbooks_doc["runbooks"]
    }
    for rb in runbooks_doc["runbooks"]:
        assert (ops_dir / "runbooks" / rb["markdown_file"]).is_file()

    for alarm in alarms_doc["alarms"]:
        assert alarm["evaluation_window_seconds"] <= 300
        assert alarm["runbook_step"] in steps_by_rb[alarm["runbook_id"]]


def test_fa8_fault_injection_recovery_drills_pass_zero_blocked(tmp_path: Path):
    out_report = tmp_path / "fault-drill.json"
    proc = run_cli(
        [
            sys.executable,
            "-m",
            "ops.fault_injection.runner",
            "--scenario",
            "all",
            "--work-dir",
            str(tmp_path / "work"),
            "--out",
            str(out_report),
        ]
    )
    assert proc.returncode == 0, proc.stderr
    report = json.loads(out_report.read_text(encoding="utf-8"))
    assert report["all_passed"] is True
    assert report["all_alarms_linked_and_exercised"] is True
    assert report["total_blocked_producers_or_merges"] == 0
    scenario_ids = {s["scenario_id"] for s in report["scenarios"]}
    assert {
        "evidence_broker_down",
        "graph_store_down",
        "bad_extractor_release",
    }.issubset(scenario_ids)
    assert all(s["alarm_fired_within_5m"] and s["service_restored"] for s in report["scenarios"])


# ============================================================================
# FA9: Cross-Cutting Hard Zeros & Contract Conformance (XC-1..8, IA-6)
# ============================================================================


def test_fa9_xc1_zero_payload_values_across_schemas_and_collectors(
    repo_root: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    invalid_dir = repo_root / "factory/specs/evidence/examples/invalid"
    for bad_file in sorted(invalid_dir.glob("*.json")):
        bad = json.loads(bad_file.read_text(encoding="utf-8"))
        with pytest.raises(ValidationError):
            validate_schema(schemas, "envelope-v2", bad)

    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-1")
    pan_sentinel = "4111-2222-3333-SENTINEL"
    email_sentinel = "alice.secret.sentinel@example.com"
    rows = [
        {
            "queryid": "xc1-q1",
            "usename": "astronomy_user",
            "application_name": "dbt",
            "datname": "astronomy_db",
            "observed_at": "2026-11-27T14:35:00Z",
            "query": (
                "INSERT INTO analytics_marts.fct_order_value (order_id) "
                f"SELECT order_id FROM analytics_staging.stg_orders WHERE email = '{email_sentinel}' "
                f"OR note = '{pan_sentinel}'"
            ),
        }
    ]
    res = ah.collect_pg_stat_statements(rows)
    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in res.events:
        validate_schema(schemas, "envelope-v2", ev)
        pipeline.process(ev, recorded_at=ev["eventTime"])
    assert_zero_payload_sentinels([e2e_runtime_env["archive_dir"]], [pan_sentinel, email_sentinel])


def test_fa9_xc2_rawref_and_versioned_producer_traceability(
    repo_root: Path,
    schemas: dict[str, Draft202012Validator],
    e2e_runtime_env: dict[str, Any],
):
    ah = require_public_module("lineage.collectors.access_history", wp="WP-26", req="XC-2")
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-2")

    valid_examples = sorted((repo_root / "factory/specs/evidence/examples").glob("*.json"))
    assert len(valid_examples) == 7
    for ex_path in valid_examples:
        ev = json.loads(ex_path.read_text(encoding="utf-8"))
        validate_schema(schemas, "envelope-v2", ev)
        assert SEMVER_PRODUCER_RE.match(ev["producer"])
        if ev["eventType"] == "EVIDENCE":
            assert ev["evidence"]["rawRef"]

    feast = json.loads(
        (repo_root / "fixtures/openlineage/feast_materialization.json").read_text(encoding="utf-8")
    )
    ol_events = ol.ingest_run_event(feast)
    ah_events = ah.collect_pg_stat_statements(
        [
            {
                "queryid": "xc2-q1",
                "application_name": "dbt",
                "datname": "astronomy_db",
                "observed_at": "2026-11-27T14:40:00Z",
                "query": "SELECT order_id FROM analytics_staging.stg_orders",
            }
        ]
    ).events

    pipeline = e2e_runtime_env["make_pipeline"]()
    for ev in [*ol_events, *ah_events]:
        assert SEMVER_PRODUCER_RE.match(ev["producer"])
        raw_ref = ev["evidence"]["rawRef"]
        assert raw_ref
        pipeline.process(ev, recorded_at=ev["eventTime"])
        resolved = pipeline.archive.resolve(raw_ref)
        assert resolved and resolved[0]["evidence"]["rawRef"] == raw_ref


def test_fa9_xc3_ia6_fail_open_emission_and_ci_unavailable_comment(
    fixtures_dir: Path,
    e2e_git_repo,
    tmp_path: Path,
):
    def down_transport(_ev: dict[str, Any]) -> None:
        raise ConnectionError("MSK broker down")

    emitter = EvidenceEmitter(down_transport, max_queue=2)
    sample = prepare_event(
        {
            "schemaVersion": "2",
            "eventType": "EVIDENCE",
            "eventTime": "2026-11-27T14:00:00Z",
            "producer": "lineage-tests/xc3@0.1.0",
            "edge": {
                "type": "CALLS",
                "from": {"namespace": "svc://otel-demo", "name": "checkout"},
                "to": {"namespace": "svc://otel-demo", "name": "payment"},
            },
            "evidence": {
                "source": "otel_span",
                "observedAt": "2026-11-27T14:00:00Z",
                "rawRef": "archive://otel_span/xc3",
                "replaces": "none",
            },
        }
    )
    assert emitter.emit(sample) is True
    emitter.close(timeout=1.0)
    assert emitter.failed == 1

    repo_dir, sha = e2e_git_repo(
        {
            ".lineage.yaml": (fixtures_dir / "onboarding/otel-orders-dbt.lineage.yaml").read_text(
                encoding="utf-8"
            ),
            "fixtures/otel-demo-3.1.0/dbt/models/staging/stg_orders.sql": "select 1\n",
        },
        message="xc3 fail-open",
    )
    out_dir = tmp_path / "xc3-out"
    manifest, record, _ = run_ci_scan(
        repo_dir=repo_dir,
        stage="proposed",
        commit=sha,
        pr=99,
        out_dir=out_dir,
        state_dir=tmp_path / "xc3-state",
        transport="unavailable",
        stub=True,
    )
    assert manifest["outcome"] == "unavailable"
    assert any(a["code"] == "LINEAGE_CHECK_UNAVAILABLE" for a in record["alerts"])

    imp = run_cli(
        ["lineage-ci", "impact", "--pr", "99", "--comment", "--out", str(out_dir)],
        cwd=repo_dir,
    )
    assert imp.returncode == 0
    comment_data = json.loads((out_dir / "comment.json").read_text(encoding="utf-8"))
    assert "lineage check unavailable" in json.dumps(comment_data).lower()


def test_fa9_xc4_openlineage_bidirectional_roundtrip_all_subtypes(
    fixtures_dir: Path,
    schemas: dict[str, Draft202012Validator],
):
    ol = require_public_module("lineage.collectors.openlineage", wp="WP-27", req="XC-4")
    all_subtypes = json.loads(
        (fixtures_dir.parent / "openlineage/all_subtypes_roundtrip.json").read_text(
            encoding="utf-8"
        )
    )
    v2_events = [
        ev
        for run_ev in all_subtypes
        for ev in ol.ingest_run_event(run_ev)
    ]
    assert v2_events
    for ev in v2_events:
        validate_schema(schemas, "envelope-v2", ev)

    reemitted = ol.emit_run_event(v2_events)
    assert ol.edge_tuples(reemitted) == ol.edge_tuples(all_subtypes)


def test_fa9_xc5_personal_data_rbac_visibility(query_api_probe: ApiProbe):
    status, body = query_api_probe.get(
        "/impact",
        params={"urn": "kafka://otel-demo/orders#shipping_address.zip_code"},
        headers={},
        wp="WP-51",
        req="XC-5",
    )
    assert status == 200
    assert body["downstream"], "Expected downstream personal elements"
    personal_targets = [
        row["target"] for row in body["downstream"] if row["target"].get("personal") is True
    ]
    assert personal_targets, "Personal element must carry personal=true"
    serialized = json.dumps(body)
    assert "sampleValue" not in serialized


def test_fa9_xc6_xc7_xc8_onboarding_conformance_and_egress_allowlist(
    repo_root: Path,
    fixtures_dir: Path,
    discovered_plugins,
):
    # XC-7: valid & invalid .lineage.yaml validation always exits 0
    onboarding = fixtures_dir / "onboarding"
    valid_proc = run_cli(
        ["lineage-ci", "validate", "--config", str(onboarding / "opentelemetry-demo.lineage.yaml")]
    )
    assert valid_proc.returncode == 0
    assert "configuration valid" in valid_proc.stdout

    invalid_proc = run_cli(
        ["lineage-ci", "validate", "--config", str(onboarding / "invalid/missing-owner.lineage.yaml")]
    )
    assert invalid_proc.returncode == 0
    assert "owner" in invalid_proc.stdout

    # XC-8: plugin conformance gate refuses extractor that assigns evidence.weight
    class BadWeightExtractor:
        name = "bad-weight"
        version = "0.1.0"
        technologies = frozenset({"python"})

        def detect(self, repo, paths):
            return []

        def inputs(self, unit):
            return []

        def extract(self, unit, ctx):
            yield {
                "schemaVersion": "2",
                "eventType": "EVIDENCE",
                "eventTime": "2026-11-27T12:00:00Z",
                "edge": {
                    "type": "CALLS",
                    "from": {"namespace": "svc://x", "name": "a"},
                    "to": {"namespace": "svc://x", "name": "b"},
                },
                "evidence": {
                    "source": "ci_static",
                    "weight": 0.6,
                    "runtime": False,
                    "observedAt": "2026-11-27T12:00:00Z",
                    "rawRef": "archive://ci_static/bad",
                    "replaces": "unit",
                },
            }

    from lineage.plugins import RepoView

    empty_repo = RepoView("dedc017", "2026-11-27T12:00:00Z", {"a.py": b"x = 1\n"})
    from lineage.plugins import UnitRef

    unit = UnitRef(urn="unit://git/r/a.py", path="a.py", files=("a.py",))
    fixture = ConformanceFixture(
        repo=empty_repo,
        unit=unit,
        expected_edges=set(),
        reformatted=empty_repo,
        renamed=empty_repo,
        unreadable=empty_repo,
    )
    checks = check_conformance(BadWeightExtractor(), fixture, deadline=2.0)
    assert checks["schema"] is False

    # XC-6: Bedrock VPC endpoint isolation + model-assisted extractor egress allow-list
    bedrock_tf = (repo_root / "infra/modules/platform/bedrock_egress/main.tf").read_text(
        encoding="utf-8"
    )
    assert "bedrock-runtime" in bedrock_tf
    assert "aws:SourceVpce" in bedrock_tf
    require_extractor(discovered_plugins, "model-assisted", wp="WP-29", req="XC-6")
