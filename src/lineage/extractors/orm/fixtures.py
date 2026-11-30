"""Offline in-memory conformance fixture for WP-24 (`ef-core-orm`)."""
from __future__ import annotations

from lineage.extractors.service_fields.common import normalized_expr_hash
from lineage.plugins import ConformanceFixture, InputRef, RepoView, UnitRef

_DEMO_PROTO = b"""syntax = "proto3";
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

_INIT_SQL = b"""CREATE DATABASE astronomy_db OWNER astronomy_user;
\\connect astronomy_db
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

_ENTITIES_CS = b"""using Microsoft.EntityFrameworkCore;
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

_CONSUMER_TEMPLATE = """using Confluent.Kafka;
using Microsoft.EntityFrameworkCore;

namespace Accounting;

internal class DBContext : DbContext
{{
    public DbSet<OrderEntity> Orders {{ get; set; }}
    public DbSet<OrderItemEntity> CartItems {{ get; set; }}
    public DbSet<ShippingEntity> Shipping {{ get; set; }}

    protected override void OnConfiguring(DbContextOptionsBuilder optionsBuilder)
    {{
        optionsBuilder.UseNpgsql("Host=postgres").UseSnakeCaseNamingConvention();
    }}
}}

internal class Consumer
{{
    private static readonly string {topic_var} = Environment.GetEnvironmentVariable("KAFKA_TOPIC") ?? "orders";
    private readonly IConsumer<string, byte[]> _consumer;

    public Consumer()
    {{
        _consumer.Subscribe({topic_var});
    }}

    private void ProcessMessage(byte[] payload)
    {{
        var {order_var} = OrderResult.Parser.ParseFrom(payload);
        using var {db_var} = new DBContext();
        var {ord_ent} = new OrderEntity
        {{
            Id = {order_var}.OrderId
        }};
        {db_var}.Add({ord_ent});
        foreach (var {item_var} in {order_var}.Items)
        {{
            var {oi_ent} = new OrderItemEntity
            {{
                ItemCostCurrencyCode = {item_var}.Cost.CurrencyCode,
                ItemCostUnits = {item_var}.Cost.Units,
                ItemCostNanos = {item_var}.Cost.Nanos,
                ProductId = {item_var}.Item.ProductId,
                Quantity = {item_var}.Item.Quantity,
                OrderId = {order_var}.OrderId
            }};
            {db_var}.Add({oi_ent});
        }}
        var {ship_ent} = new ShippingEntity
        {{
            ShippingTrackingId = {order_var}.ShippingTrackingId,
            ShippingCostCurrencyCode = {order_var}.ShippingCost.CurrencyCode,
            ShippingCostUnits = {order_var}.ShippingCost.Units,
            ShippingCostNanos = {order_var}.ShippingCost.Nanos,
            StreetAddress = {order_var}.ShippingAddress.StreetAddress,
            City = {order_var}.ShippingAddress.City,
            State = {order_var}.ShippingAddress.State,
            Country = {order_var}.ShippingAddress.Country,
            ZipCode = {order_var}.ShippingAddress.ZipCode,
            OrderId = {order_var}.OrderId
        }};
        {db_var}.Add({ship_ent});
        {db_var}.SaveChanges();
    }}
}}
"""


def _expected_accounting_edges() -> tuple[dict, ...]:
    edges: list[dict] = [
        {
            "type": "CONSUMES",
            "from": {"namespace": "kafka://otel-demo", "name": "orders"},
            "to": {"namespace": "svc://otel-demo", "name": "accounting"},
        }
    ]

    mappings = [
        ("astronomy_db.accounting.order", "order_id", "order_id"),
        ("astronomy_db.accounting.orderitem", "items[].cost.currency_code", "item_cost_currency_code"),
        ("astronomy_db.accounting.orderitem", "items[].cost.units", "item_cost_units"),
        ("astronomy_db.accounting.orderitem", "items[].cost.nanos", "item_cost_nanos"),
        ("astronomy_db.accounting.orderitem", "items[].item.product_id", "product_id"),
        ("astronomy_db.accounting.orderitem", "items[].item.quantity", "quantity"),
        ("astronomy_db.accounting.orderitem", "order_id", "order_id"),
        ("astronomy_db.accounting.shipping", "shipping_tracking_id", "shipping_tracking_id"),
        ("astronomy_db.accounting.shipping", "shipping_cost.currency_code", "shipping_cost_currency_code"),
        ("astronomy_db.accounting.shipping", "shipping_cost.units", "shipping_cost_units"),
        ("astronomy_db.accounting.shipping", "shipping_cost.nanos", "shipping_cost_nanos"),
        ("astronomy_db.accounting.shipping", "shipping_address.street_address", "street_address"),
        ("astronomy_db.accounting.shipping", "shipping_address.city", "city"),
        ("astronomy_db.accounting.shipping", "shipping_address.state", "state"),
        ("astronomy_db.accounting.shipping", "shipping_address.country", "country"),
        ("astronomy_db.accounting.shipping", "shipping_address.zip_code", "zip_code"),
        ("astronomy_db.accounting.shipping", "order_id", "order_id"),
    ]
    by_table: dict[str, list[str]] = {}
    for table_name, src_f, dst_col in mappings:
        by_table.setdefault(table_name, []).append(dst_col)
        eh = normalized_expr_hash(
            "IDENTITY",
            [f"kafka://otel-demo/orders#{src_f}"],
            f"postgres://astronomy-db/{table_name}#{dst_col}",
            f"ormMap({dst_col})",
        )
        edges.append(
            {
                "type": "DERIVES",
                "from": {"namespace": "kafka://otel-demo", "name": "orders"},
                "to": {"namespace": "postgres://astronomy-db", "name": table_name},
                "elements": [{"from": src_f, "to": dst_col, "class": "DIRECT", "subtype": "IDENTITY", "exprHash": eh}],
            }
        )
    for table_name, cols in sorted(by_table.items()):
        edges.append(
            {
                "type": "WRITES",
                "from": {"namespace": "svc://otel-demo", "name": "accounting"},
                "to": {"namespace": "postgres://astronomy-db", "name": table_name},
                "columns": sorted(set(cols)),
            }
        )
    return tuple(edges)


def conformance_fixture() -> ConformanceFixture:
    commit = "c" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "services": [{"name": "accounting", "path": "src/accounting", "language": "csharp", "extractors": ["ef-core-orm"]}],
        "schemas": [
            {"kind": "protobuf", "path": "pb/demo.proto"},
            {"kind": "sql-ddl", "path": "src/postgresql/init.sql"},
        ],
    }
    consumer_orig = _CONSUMER_TEMPLATE.format(
        topic_var="TopicName",
        order_var="order",
        db_var="dbContext",
        ord_ent="orderEntity",
        item_var="item",
        oi_ent="orderItem",
        ship_ent="shipping",
    ).encode()
    consumer_reformatted = (
        "// reformatted C# fixture\n"
        + consumer_orig.decode().replace("    ", "  ").replace("\n", "\n\n")
    ).encode()
    consumer_renamed = _CONSUMER_TEMPLATE.format(
        topic_var="KafkaTopic",
        order_var="parsedOrder",
        db_var="ctxDb",
        ord_ent="ordRecord",
        item_var="lineItem",
        oi_ent="itemRecord",
        ship_ent="shipRecord",
    ).encode()

    base_files = {
        "pb/demo.proto": _DEMO_PROTO,
        "src/postgresql/init.sql": _INIT_SQL,
        "src/accounting/Entities.cs": _ENTITIES_CS,
        "src/accounting/Consumer.cs": consumer_orig,
    }
    repo = RepoView(commit, ts, base_files, config=cfg)
    unit = UnitRef(
        urn="unit://git/opentelemetry-demo/src/accounting",
        path="src/accounting",
        files=("src/accounting/Consumer.cs", "src/accounting/Entities.cs"),
        name="accounting",
        kind="services",
        environment="otel-demo",
        input_refs=(InputRef("pb/demo.proto"), InputRef("src/postgresql/init.sql")),
    )
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=_expected_accounting_edges(),
        reformatted=RepoView(commit, ts, {**base_files, "src/accounting/Consumer.cs": consumer_reformatted}, config=cfg),
        renamed=RepoView(commit, ts, {**base_files, "src/accounting/Consumer.cs": consumer_renamed}, config=cfg),
        unreadable=UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, unit.input_refs),
        minimum_precision=0.95,
        minimum_recall=0.95,
        deadline_seconds=2.0,
    )
