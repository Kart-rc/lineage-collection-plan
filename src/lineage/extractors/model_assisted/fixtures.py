"""Offline seccomp-safe conformance fixture for WP-29 (`model-assisted`)."""
from __future__ import annotations

from lineage.extractors.service_fields.common import normalized_expr_hash
from lineage.plugins import ConformanceFixture, InputRef, RepoView, UnitRef

_DEMO_PROTO = b"""syntax = "proto3";
package oteldemo;

service EmailService {
    rpc SendOrderConfirmation(SendOrderConfirmationRequest) returns (Empty) {}
}
message Empty {}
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
message SendOrderConfirmationRequest {
    string email = 1;
    OrderResult order = 2;
}
"""

_EMAIL_RB_TEMPLATE = """post "/send_order_confirmation" do
  {req_var} = JSON.parse(request.body.read, object_class: OpenStruct)
  current_span = OpenTelemetry::Trace.current_span
  current_span.add_attributes({{
    "demo.order.id" => {req_var}.order.order_id,
  }})
  send_email({req_var})
end

def send_email({req_var})
  {leak_var} = client.fetch_number_value(flag_key: "emailMemoryLeak", default_value: 0)
  {body_var} = erb(:confirmation, locals: {{ order: {req_var}.order }})
  Pony.mail(
    to: {req_var}.email,
    from: "noreply@example.com",
    subject: "Your confirmation email",
    body: {body_var},
    via: :test
  )
end
"""

_CONFIRMATION_ERB_TEMPLATE = """<html>
  <body>
    <p><%= order.order_id %></p>
    <p><%= order.shipping_tracking_id %></p>
    <p><%= order.shipping_cost.units %>.<%= order.shipping_cost.nanos %> <%= order.shipping_cost.currency_code %></p>
    <p><%= order.shipping_address.street_address_1 %>, <%= order.shipping_address.street_address_2 %>, <%= order.shipping_address.city %>, <%= order.shipping_address.country %> <%= order.shipping_address.zip_code %></p>
    <% order.items.each do |{item_var}| %>
      <td><%= {item_var}.item.product_id %></td>
      <td><%= {item_var}.item.quantity %></td>
      <td><%= {item_var}.cost.units %>.<%= {item_var}.cost.nanos %> <%= {item_var}.cost.currency_code %></td>
    <% end %>
  </body>
</html>
"""


def _expected_verified_edges() -> tuple[dict, ...]:
    edges: list[dict] = [
        {
            "type": "CONFIGURES",
            "from": {"namespace": "flag://otel-demo", "name": "emailMemoryLeak"},
            "to": {"namespace": "svc://otel-demo", "name": "email"},
        }
    ]
    req_ns = "api://otel-demo"
    req_name = "email/SendOrderConfirmation/request"

    # Span attribute
    span_eh = normalized_expr_hash("IDENTITY", [f"{req_ns}/{req_name}#order.order_id"], "otel://otel-demo/email/span#demo.order.id", "spanAttr(demo.order.id)")
    edges.append(
        {
            "type": "DERIVES",
            "from": {"namespace": req_ns, "name": req_name},
            "to": {"namespace": "otel://otel-demo", "name": "email/span"},
            "elements": [{"from": "order.order_id", "to": "demo.order.id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": span_eh}],
        }
    )

    # Mail recipient + 13 valid ERB fields (street_address_1 & street_address_2 rejected!)
    valid_mappings = [
        ("email", "email", "erbMail(email)"),
        ("order.order_id", "order_id", "erbRender(order.order_id)"),
        ("order.shipping_tracking_id", "shipping_tracking_id", "erbRender(order.shipping_tracking_id)"),
        ("order.shipping_cost.units", "shipping_cost.units", "erbRender(order.shipping_cost.units)"),
        ("order.shipping_cost.nanos", "shipping_cost.nanos", "erbRender(order.shipping_cost.nanos)"),
        ("order.shipping_cost.currency_code", "shipping_cost.currency_code", "erbRender(order.shipping_cost.currency_code)"),
        ("order.shipping_address.city", "shipping_address.city", "erbRender(order.shipping_address.city)"),
        ("order.shipping_address.country", "shipping_address.country", "erbRender(order.shipping_address.country)"),
        ("order.shipping_address.zip_code", "shipping_address.zip_code", "erbRender(order.shipping_address.zip_code)"),
        ("order.items[].item.product_id", "items[].item.product_id", "erbRender(order.items[].item.product_id)"),
        ("order.items[].item.quantity", "items[].item.quantity", "erbRender(order.items[].item.quantity)"),
        ("order.items[].cost.units", "items[].cost.units", "erbRender(order.items[].cost.units)"),
        ("order.items[].cost.nanos", "items[].cost.nanos", "erbRender(order.items[].cost.nanos)"),
        ("order.items[].cost.currency_code", "items[].cost.currency_code", "erbRender(order.items[].cost.currency_code)"),
    ]
    for src_f, dst_f, tmpl in valid_mappings:
        eh = normalized_expr_hash("IDENTITY", [f"{req_ns}/{req_name}#{src_f}"], f"svc://otel-demo/email#{dst_f}", tmpl)
        edges.append(
            {
                "type": "DERIVES",
                "from": {"namespace": req_ns, "name": req_name},
                "to": {"namespace": "svc://otel-demo", "name": "email"},
                "elements": [{"from": src_f, "to": dst_f, "class": "DIRECT", "subtype": "IDENTITY", "exprHash": eh}],
            }
        )
    return tuple(edges)


def conformance_fixture() -> ConformanceFixture:
    commit = "d" * 40
    ts = "2026-11-28T00:00:00Z"
    cfg = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "services": [{"name": "email", "path": "src/email", "language": "ruby", "extractors": ["model-assisted"]}],
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    rb_orig = _EMAIL_RB_TEMPLATE.format(req_var="data", leak_var="memory_leak_multiplier", body_var="confirmation_content").encode()
    erb_orig = _CONFIRMATION_ERB_TEMPLATE.format(item_var="item").encode()

    rb_reformatted = ("# reformatted ruby\n" + rb_orig.decode().replace("  ", "    ").replace("\n", "\n\n")).encode()
    erb_reformatted = ("<!-- reformatted erb -->\n" + erb_orig.decode().replace("  ", "    ")).encode()

    rb_renamed = _EMAIL_RB_TEMPLATE.format(req_var="payload", leak_var="leak_factor", body_var="rendered_html").encode()
    erb_renamed = _CONFIRMATION_ERB_TEMPLATE.format(item_var="line_item").encode()

    base_files = {
        "pb/demo.proto": _DEMO_PROTO,
        "src/email/email_server.rb": rb_orig,
        "src/email/views/confirmation.erb": erb_orig,
    }
    repo = RepoView(commit, ts, base_files, config=cfg)
    unit = UnitRef(
        urn="unit://git/opentelemetry-demo/src/email",
        path="src/email",
        files=("src/email/email_server.rb", "src/email/views/confirmation.erb"),
        name="email",
        kind="services",
        environment="otel-demo",
        input_refs=(InputRef("pb/demo.proto"),),
    )
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=_expected_verified_edges(),
        reformatted=RepoView(
            commit,
            ts,
            {"pb/demo.proto": _DEMO_PROTO, "src/email/email_server.rb": rb_reformatted, "src/email/views/confirmation.erb": erb_reformatted},
            config=cfg,
        ),
        renamed=RepoView(
            commit,
            ts,
            {"pb/demo.proto": _DEMO_PROTO, "src/email/email_server.rb": rb_renamed, "src/email/views/confirmation.erb": erb_renamed},
            config=cfg,
        ),
        unreadable=UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, unit.input_refs),
        minimum_precision=0.80,
        minimum_recall=0.0,
        deadline_seconds=2.0,
    )
