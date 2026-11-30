"""Self-contained ConformanceFixture for WP-21 protobuf extractor."""
from __future__ import annotations

from lineage.plugins import ConformanceFixture, InputRef, RepoView, UnitRef

_DEMO_PROTO_SUBSET = b"""syntax = "proto3";
package oteldemo;

service CartService {
    rpc GetCart(GetCartRequest) returns (Cart) {}
}
message CartItem {
    string product_id = 1;
    int32 quantity = 2;
}
message GetCartRequest {
    string user_id = 1;
}
message Cart {
    string user_id = 1;
    repeated CartItem items = 2;
}

service ProductCatalogService {
    rpc GetProduct(GetProductRequest) returns (Product) {}
}
message GetProductRequest {
    string id = 1;
}
message Product {
    string id = 1;
    Money price_usd = 5;
}

service ShippingService {
    rpc GetQuote(GetQuoteRequest) returns (GetQuoteResponse) {}
    rpc ShipOrder(ShipOrderRequest) returns (ShipOrderResponse) {}
}
message GetQuoteRequest {
    Address address = 1;
    repeated CartItem items = 2;
}
message GetQuoteResponse {
    Money cost_usd = 1;
}
message ShipOrderRequest {
    Address address = 1;
    repeated CartItem items = 2;
}
message ShipOrderResponse {
    string tracking_id = 1;
}

message Address {
    string street_address = 1;
    string city = 2;
    string state = 3;
    string country = 4;
    string zip_code = 5;
}

message Money {
    string currency_code = 1;
    int64 units = 2;
    int32 nanos = 3;
}

service PaymentService {
    rpc Charge(ChargeRequest) returns (ChargeResponse) {}
}
message CreditCardInfo {
    string credit_card_number = 1;
    int32 credit_card_cvv = 2;
    int32 credit_card_expiration_year = 3;
    int32 credit_card_expiration_month = 4;
}
message ChargeRequest {
    Money amount = 1;
    CreditCardInfo credit_card = 2;
}
message ChargeResponse {
    string transaction_id = 1;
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

service CheckoutService {
    rpc PlaceOrder(PlaceOrderRequest) returns (PlaceOrderResponse) {}
}
message PlaceOrderRequest {
    string user_id = 1;
    string user_currency = 2;
    Address address = 3;
    string email = 5;
    CreditCardInfo credit_card = 6;
}
message PlaceOrderResponse {
    OrderResult order = 1;
}
"""

_DEMO_PROTO_REFORMATTED = b"""// Reformatted & reordered declarations (C8/metamorphic)
syntax = "proto3";
package oteldemo;

message Money {
    int32 nanos = 3;
    int64 units = 2;
    string currency_code = 1;
}
message Address {
    string zip_code = 5;
    string country = 4;
    string state = 3;
    string city = 2;
    string street_address = 1;
}
message CartItem { string product_id = 1; int32 quantity = 2; }
message CreditCardInfo {
    int32 credit_card_expiration_month = 4;
    int32 credit_card_expiration_year = 3;
    int32 credit_card_cvv = 2;
    string credit_card_number = 1;
}
message OrderItem { Money cost = 2; CartItem item = 1; }
message OrderResult {
    repeated OrderItem items = 5;
    Address shipping_address = 4;
    Money shipping_cost = 3;
    string shipping_tracking_id = 2;
    string order_id = 1;
}
message GetCartRequest { string user_id = 1; }
message Cart { string user_id = 1; repeated CartItem items = 2; }
service CartService { rpc GetCart(GetCartRequest) returns (Cart); }
message GetProductRequest { string id = 1; }
message Product { string id = 1; Money price_usd = 5; }
service ProductCatalogService { rpc GetProduct(GetProductRequest) returns (Product); }
message GetQuoteRequest { Address address = 1; repeated CartItem items = 2; }
message GetQuoteResponse { Money cost_usd = 1; }
message ShipOrderRequest { Address address = 1; repeated CartItem items = 2; }
message ShipOrderResponse { string tracking_id = 1; }
service ShippingService {
    rpc GetQuote(GetQuoteRequest) returns (GetQuoteResponse);
    rpc ShipOrder(ShipOrderRequest) returns (ShipOrderResponse);
}
message ChargeRequest { Money amount = 1; CreditCardInfo credit_card = 2; }
message ChargeResponse { string transaction_id = 1; }
service PaymentService { rpc Charge(ChargeRequest) returns (ChargeResponse); }
message PlaceOrderRequest {
    CreditCardInfo credit_card = 6;
    string email = 5;
    Address address = 3;
    string user_currency = 2;
    string user_id = 1;
}
message PlaceOrderResponse { OrderResult order = 1; }
service CheckoutService { rpc PlaceOrder(PlaceOrderRequest) returns (PlaceOrderResponse); }
"""

# C2 package rename (hipstershop -> oteldemo): field numbers & types unchanged -> identical edges & exprHashes
_DEMO_PROTO_RENAMED_PKG = _DEMO_PROTO_SUBSET.replace(b"package oteldemo;", b"package hipstershop;")


def conformance_fixture() -> ConformanceFixture:
    commit = "b" * 40
    timestamp = "2026-11-28T00:00:00Z"
    config = {
        "version": 1,
        "repository": "opentelemetry-demo",
        "environment": "otel-demo",
        "owner": "team-platform",
        "schemas": [{"kind": "protobuf", "path": "pb/demo.proto"}],
    }
    repo = RepoView(commit, timestamp, {"pb/demo.proto": _DEMO_PROTO_SUBSET}, config=config)
    reformatted = RepoView(commit, timestamp, {"pb/demo.proto": _DEMO_PROTO_REFORMATTED}, config=config)
    renamed = RepoView(commit, timestamp, {"pb/demo.proto": _DEMO_PROTO_RENAMED_PKG}, config=config)

    unit = UnitRef(
        urn="unit://git/opentelemetry-demo/pb/demo.proto",
        path="pb/demo.proto",
        files=("pb/demo.proto",),
        name="demo",
        kind="schemas",
        environment="otel-demo",
        input_refs=(InputRef("pb/demo.proto"),),
    )
    expected_edges = (
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "shipping/POST%20/get-quote/request"},
            "to": {"namespace": "api://otel-demo", "name": "shipping/POST%20/get-quote/request"},
            "elements": [
                {"from": "address.street_address", "to": "address.street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:188268ba7b9d822649551e63840b5f005145e927e3f338a195cd85115fab1cf1"},
                {"from": "address.city", "to": "address.city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:4157a6a1f32e94fa6bd2b2668f7e2583c9841627d1c94ea2d8a499cca92238ea"},
                {"from": "address.state", "to": "address.state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:ff214892b0a415f4bf1e63ad93a032a32dffe0015af6f27a90b69b80c965ae5d"},
                {"from": "address.country", "to": "address.country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:93286f913622d38e2a6f66f99adeaf37868421726a30d493ba504e8e03937416"},
                {"from": "address.zip_code", "to": "address.zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9e546c069e5e7b8fbeb25cc7cb0b31e3b84983516e3bb7cdd9e8903ede0fa3a6"},
                {"from": "items[].product_id", "to": "items[].product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:55fe7f971402f2a75ce015ee5a3756595d00076ff8b2ba225d8b43fc4a402873"},
                {"from": "items[].quantity", "to": "items[].quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:e7c3f4dc34bbd7982f18bb2c7b242f24225b4107299ac2070c3d63441be70ee4"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "shipping/POST%20/ship-order/request"},
            "to": {"namespace": "api://otel-demo", "name": "shipping/POST%20/ship-order/request"},
            "elements": [
                {"from": "address.street_address", "to": "address.street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:188268ba7b9d822649551e63840b5f005145e927e3f338a195cd85115fab1cf1"},
                {"from": "address.city", "to": "address.city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:4157a6a1f32e94fa6bd2b2668f7e2583c9841627d1c94ea2d8a499cca92238ea"},
                {"from": "address.state", "to": "address.state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:ff214892b0a415f4bf1e63ad93a032a32dffe0015af6f27a90b69b80c965ae5d"},
                {"from": "address.country", "to": "address.country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:93286f913622d38e2a6f66f99adeaf37868421726a30d493ba504e8e03937416"},
                {"from": "address.zip_code", "to": "address.zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9e546c069e5e7b8fbeb25cc7cb0b31e3b84983516e3bb7cdd9e8903ede0fa3a6"},
                {"from": "items[].product_id", "to": "items[].product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:55fe7f971402f2a75ce015ee5a3756595d00076ff8b2ba225d8b43fc4a402873"},
                {"from": "items[].quantity", "to": "items[].quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:e7c3f4dc34bbd7982f18bb2c7b242f24225b4107299ac2070c3d63441be70ee4"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "payment/Charge/request"},
            "to": {"namespace": "api://otel-demo", "name": "payment/Charge/request"},
            "elements": [
                {"from": "amount.currency_code", "to": "amount.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:188268ba7b9d822649551e63840b5f005145e927e3f338a195cd85115fab1cf1"},
                {"from": "amount.units", "to": "amount.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:85dea9e64a87e686f8719d3eb682529faccff5197c1c2e725587143a76e06edc"},
                {"from": "amount.nanos", "to": "amount.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:37fb10b1a9f4f516324efaa1d436842b696e7ec78fdedd92ae91d03d425945a9"},
                {"from": "credit_card.credit_card_number", "to": "credit_card.credit_card_number", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:55fe7f971402f2a75ce015ee5a3756595d00076ff8b2ba225d8b43fc4a402873"},
                {"from": "credit_card.credit_card_cvv", "to": "credit_card.credit_card_cvv", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:e7c3f4dc34bbd7982f18bb2c7b242f24225b4107299ac2070c3d63441be70ee4"},
                {"from": "credit_card.credit_card_expiration_year", "to": "credit_card.credit_card_expiration_year", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:df17a889faee354790250d25d12909dae04459a7018302c1ad3c8adc44e02a46"},
                {"from": "credit_card.credit_card_expiration_month", "to": "credit_card.credit_card_expiration_month", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:a956f7b06b7c32fc48725be22eabde0c8b1f037b4ef032159c69f41047dfa858"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "shipping/POST%20/get-quote/response"},
            "to": {"namespace": "api://otel-demo", "name": "shipping/POST%20/get-quote/response"},
            "elements": [
                {"from": "cost_usd.currency_code", "to": "cost_usd.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:188268ba7b9d822649551e63840b5f005145e927e3f338a195cd85115fab1cf1"},
                {"from": "cost_usd.units", "to": "cost_usd.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:85dea9e64a87e686f8719d3eb682529faccff5197c1c2e725587143a76e06edc"},
                {"from": "cost_usd.nanos", "to": "cost_usd.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:37fb10b1a9f4f516324efaa1d436842b696e7ec78fdedd92ae91d03d425945a9"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/response"},
            "to": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/response"},
            "elements": [
                {"from": "order.order_id", "to": "order.order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:188268ba7b9d822649551e63840b5f005145e927e3f338a195cd85115fab1cf1"},
                {"from": "order.shipping_tracking_id", "to": "order.shipping_tracking_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:4157a6a1f32e94fa6bd2b2668f7e2583c9841627d1c94ea2d8a499cca92238ea"},
                {"from": "order.shipping_cost.currency_code", "to": "order.shipping_cost.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:dc3f6d2972ac10f238e8c9dc49a8232db37f02ad92326cdcca9fb6be7e8bba07"},
                {"from": "order.shipping_cost.units", "to": "order.shipping_cost.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:a4324ef46209082343a6ce0be749a47f3aac101850588ab6eeb92ece1a6f099b"},
                {"from": "order.shipping_cost.nanos", "to": "order.shipping_cost.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:a5f724836804b7a25044ab14a12438ffa6f2bdd4c081b8723d410ae72c811aaf"},
                {"from": "order.shipping_address.street_address", "to": "order.shipping_address.street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:6e6d2c4031769e1162b004282814bd2ac97c430474fefe8db992ebad9fa49fe4"},
                {"from": "order.shipping_address.city", "to": "order.shipping_address.city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:524b07c4c0d0a8c5f3d707f98f16e395343842880bd1af684f9a3b0edc450759"},
                {"from": "order.shipping_address.state", "to": "order.shipping_address.state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:dce73fd3cb54df47ae43fd1515c6c0d4a741dcf597d5c49c96256382ddd19226"},
                {"from": "order.shipping_address.country", "to": "order.shipping_address.country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:1d5062f72f6741375dc3002ea4f8318a83423aba87a1631cf9070d36db657825"},
                {"from": "order.shipping_address.zip_code", "to": "order.shipping_address.zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:6d420f5e90ccc9b67de3bc3548d8a1eb86164279dc1f260a4d5f6a745e065d16"},
                {"from": "order.items[].item.product_id", "to": "order.items[].item.product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:a15581f92fd5f73428e1ab0f6285e6358586cff6b8eded1f1e04262b8f0724e8"},
                {"from": "order.items[].item.quantity", "to": "order.items[].item.quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:7686dcb379b226ef3f601cbe2ec37df57700acba2495987491a66e98ba49540a"},
                {"from": "order.items[].cost.currency_code", "to": "order.items[].cost.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:96237cf81d1ae00d202d3806617fba95f02f0d8362d7360911295084de7c5709"},
                {"from": "order.items[].cost.units", "to": "order.items[].cost.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:13f2f485c6b11f7eac1b17bb8e5978c49c3aa8ab906ade9684b99ba2966e2b30"},
                {"from": "order.items[].cost.nanos", "to": "order.items[].cost.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:81b8deb1d7f69d85332199a91c363b2b2cb4d4c77344c5970b382e2385a1ba0e"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "product-catalog/GetProduct/response"},
            "to": {"namespace": "api://otel-demo", "name": "product-catalog/GetProduct/response"},
            "elements": [
                {"from": "id", "to": "id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
                {"from": "price_usd.currency_code", "to": "price_usd.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:3515f0719ac9483ae3988560c81f10d997c35517c5ebd49a014e3fabf25589f6"},
                {"from": "price_usd.units", "to": "price_usd.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:4c29b86edc00bf1beeba6e59fc1d78c56d2c64d4c36f85002eb2345b4220ef33"},
                {"from": "price_usd.nanos", "to": "price_usd.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:c55e8a6c316aec8eddc300a4c44b83039727531b04e9635fb20f9c8827bce4cb"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "product-catalog/GetProduct/request"},
            "to": {"namespace": "api://otel-demo", "name": "product-catalog/GetProduct/request"},
            "elements": [
                {"from": "id", "to": "id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "kafka://otel-demo", "name": "orders"},
            "to": {"namespace": "kafka://otel-demo", "name": "orders"},
            "elements": [
                {"from": "order_id", "to": "order_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
                {"from": "shipping_tracking_id", "to": "shipping_tracking_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:8ac5663efbf9c09f37819da15eadf77f033dcd1373ab4a02ff9c75cf66f06815"},
                {"from": "shipping_cost.currency_code", "to": "shipping_cost.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9bea318961e159981f6a26b75ae9c47f3ffa35cf435d49684bd79c59e288af26"},
                {"from": "shipping_cost.units", "to": "shipping_cost.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:3fe73313f2a555387c3d86a240271dc3cfed6116ad326d85b98f213c3cefc495"},
                {"from": "shipping_cost.nanos", "to": "shipping_cost.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:460c541b77691e85f634500df5d1452b72c1dc01d3aa21baca88cbf2922bfe28"},
                {"from": "shipping_address.street_address", "to": "shipping_address.street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:aa632f9850eea096c2cecd0c4a52e6fe03dec4ff31c99070f82e7dd331060e52"},
                {"from": "shipping_address.city", "to": "shipping_address.city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9f76164a0ce0964349b1f3f5125f9f0069cd0e754143de03d1693065334c2118"},
                {"from": "shipping_address.state", "to": "shipping_address.state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:61205691d7f9efb194d4316787af0aa2f7edfaeddab26118fb9bfbaf23b51d57"},
                {"from": "shipping_address.country", "to": "shipping_address.country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:10d542b2c1d8c4b2b89bf91e0fa6719192648273362680b5802b5a91ca5d4feb"},
                {"from": "shipping_address.zip_code", "to": "shipping_address.zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:c430de7505b134509fe0e8500fad8aff0ca0033da5b3d196e80622628c207780"},
                {"from": "items[].item.product_id", "to": "items[].item.product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:3e4ecc7cc94fb38e03dfa034b27c9522e20af5865b3e8bd0da21bd2d80529849"},
                {"from": "items[].item.quantity", "to": "items[].item.quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:b7304faf1844d4e04fc0b2e61712bf1d563bcb7ab3bb7897d2d9914d04da09b9"},
                {"from": "items[].cost.currency_code", "to": "items[].cost.currency_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:7b1c0924360aaff0f1c6e4e0d57146f25bb6b5da41115fd5bbcb5b2a6c9d2d7b"},
                {"from": "items[].cost.units", "to": "items[].cost.units", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:04fdd72a711cbc214e8a2cc284f6b54a9922908ae91bedea42264609a2d9249e"},
                {"from": "items[].cost.nanos", "to": "items[].cost.nanos", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9d0f04e192902e57ccdf38c0f889c4425c393cd509dec91bc52c5a55b55fca54"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "shipping/POST%20/ship-order/response"},
            "to": {"namespace": "api://otel-demo", "name": "shipping/POST%20/ship-order/response"},
            "elements": [
                {"from": "tracking_id", "to": "tracking_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "payment/Charge/response"},
            "to": {"namespace": "api://otel-demo", "name": "payment/Charge/response"},
            "elements": [
                {"from": "transaction_id", "to": "transaction_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "cart/GetCart/response"},
            "to": {"namespace": "api://otel-demo", "name": "cart/GetCart/response"},
            "elements": [
                {"from": "user_id", "to": "user_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
                {"from": "items[].product_id", "to": "items[].product_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:55fe7f971402f2a75ce015ee5a3756595d00076ff8b2ba225d8b43fc4a402873"},
                {"from": "items[].quantity", "to": "items[].quantity", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:e7c3f4dc34bbd7982f18bb2c7b242f24225b4107299ac2070c3d63441be70ee4"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
            "to": {"namespace": "api://otel-demo", "name": "checkout/PlaceOrder/request"},
            "elements": [
                {"from": "user_id", "to": "user_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
                {"from": "user_currency", "to": "user_currency", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:8ac5663efbf9c09f37819da15eadf77f033dcd1373ab4a02ff9c75cf66f06815"},
                {"from": "address.street_address", "to": "address.street_address", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:9bea318961e159981f6a26b75ae9c47f3ffa35cf435d49684bd79c59e288af26"},
                {"from": "address.city", "to": "address.city", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:2e0fc671e46d894b60f2e98f1113b5b8c5ec07be97b4764b5884d7eba7e0792b"},
                {"from": "address.state", "to": "address.state", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:e1a87810bac58bd9c8697e0770aea672a32c7e874c30eaca054455ba7e5ae43b"},
                {"from": "address.country", "to": "address.country", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:3e773f704238529ad4ea79ab88e8c460003469f97161cf44d4cdc5e1d98c58a8"},
                {"from": "address.zip_code", "to": "address.zip_code", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d901dd78d18a524ec43149ce05c95bc7f353105ffce3881ae984f32bcad83414"},
                {"from": "email", "to": "email", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:846f22b69926c3aaf0bc82fefdef56d3cd1bdf1d488ab8adb231193df3e873a9"},
                {"from": "credit_card.credit_card_number", "to": "credit_card.credit_card_number", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:0ceb95b57173e6be27f7f45ed0377c2035c7ac93de7866b6faeabbabab0e78b4"},
                {"from": "credit_card.credit_card_cvv", "to": "credit_card.credit_card_cvv", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:2ad3acfe38f2ba68a1801dd684d1f8deacaf9a05fb7864c620445f5f8f6ef5b7"},
                {"from": "credit_card.credit_card_expiration_year", "to": "credit_card.credit_card_expiration_year", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:0147ec4c8cf16400f727bc847309a48c17e3d2cf701f44ed337da360ec946e18"},
                {"from": "credit_card.credit_card_expiration_month", "to": "credit_card.credit_card_expiration_month", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:a8742e0abb021b398182397fe17e843d51488d54400a8cdbd3748d18228ed792"},
            ],
        },
        {
            "type": "DERIVES",
            "from": {"namespace": "api://otel-demo", "name": "cart/GetCart/request"},
            "to": {"namespace": "api://otel-demo", "name": "cart/GetCart/request"},
            "elements": [
                {"from": "user_id", "to": "user_id", "class": "DIRECT", "subtype": "IDENTITY", "exprHash": "sha256:d7bfc5416c2dd93426f5e2ed8d59fe8dc9990c74c2fae4ec50805f8473af630d"},
            ],
        },
    )
    unreadable = UnitRef(unit.urn, unit.path, (), unit.name, unit.kind, unit.environment, ())
    return ConformanceFixture(
        repo=repo,
        unit=unit,
        expected_edges=expected_edges,
        reformatted=reformatted,
        renamed=renamed,
        unreadable=unreadable,
        minimum_precision=0.95,
        minimum_recall=0.95,
        deadline_seconds=5.0,
    )
