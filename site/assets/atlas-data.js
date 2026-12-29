/* Facts behind the lineage map on index.html (UMD, no DOM).
   Calls, fields and code lines come from fixtures/otel-demo-3.1.0/golden-graph.json; "seen" comes from
   capture-2026-11-27/observed-edges.json. tests/test_site_atlas.py fails if they drift apart.
   Domains and business apps are an illustrative grouping. */
(function (root, factory) {
  if (typeof module === "object" && module.exports) {
    module.exports = factory();
  } else {
    root.LineageAtlasData = factory();
  }
})(typeof globalThis !== "undefined" ? globalThis : this, function () {
  "use strict";

  const DOMAINS = [
    { id: "store", name: "Storefront", role: "Shows the shop and finds products", apps: [
      { id: "web", name: "Web shop", svcs: ["frontend-proxy", "frontend"] },
      { id: "disc", name: "Product discovery", svcs: ["product-catalog", "ad", "recommendation"] }] },
    { id: "orders", name: "Orders", role: "Prices, charges and publishes the order", apps: [
      { id: "pay", name: "Checkout and payment", svcs: ["checkout", "payment"] },
      { id: "cart", name: "Cart and pricing", svcs: ["cart", "currency"] }] },
    { id: "fin", name: "Finance and risk", role: "Books the order and checks for fraud", apps: [
      { id: "ledger", name: "Finance ledger", svcs: ["accounting"] },
      { id: "fraud", name: "Fraud watch", svcs: ["fraud-detection"] }] },
    { id: "ship", name: "Fulfilment", role: "Quotes, ships and emails the customer", apps: [
      { id: "deliv", name: "Delivery", svcs: ["shipping", "quote"] },
      { id: "notice", name: "Customer notices", svcs: ["email"] }] },
  ];

  const LANG = {
    "frontend-proxy": "Envoy", frontend: "TypeScript", "product-catalog": "Go", ad: "Java",
    recommendation: "Python", checkout: "Go", payment: "JavaScript", cart: "C#", currency: "C++",
    accounting: "C#", "fraud-detection": "Kotlin", shipping: "Rust", quote: "PHP", email: "Ruby",
  };

  /* [caller, callee, seen running on 27 November (1) or found in code only (0)] */
  const CALLS = [
    ["load-generator", "frontend-proxy", 1],
    ["frontend-proxy", "frontend", 1],
    ["frontend", "ad", 1],
    ["frontend", "recommendation", 1],
    ["frontend", "product-catalog", 1],
    ["frontend", "cart", 1],
    ["frontend", "checkout", 1],
    ["frontend", "shipping", 0],
    ["frontend", "currency", 0],
    ["checkout", "cart", 1],
    ["checkout", "product-catalog", 1],
    ["checkout", "currency", 1],
    ["checkout", "shipping", 1],
    ["checkout", "payment", 1],
    ["checkout", "email", 1],
    ["recommendation", "product-catalog", 1],
    ["shipping", "quote", 1],
  ];

  /* The orders topic: who writes and who reads. Both hops were seen running. */
  const TOPIC = { name: "orders", writer: "checkout", readers: ["accounting", "fraud-detection"] };

  /* Stores scored apart from the 20 connections above: [service, verb, store, seen running] */
  const STORES = [
    ["cart", "reads and writes", "valkey-cart", 0],
    ["product-catalog", "reads", "catalog.products", 1],
    ["accounting", "writes", "accounting.order", 1],
    ["accounting", "writes", "accounting.orderitem", 1],
    ["accounting", "writes", "accounting.shipping", 1],
  ];

  /* Every field on the orders topic. from: [service, message, field, how, code line]; to: [table, column, code line] */
  const TOPIC_FIELDS = [
    { field: "order_id",
      from: [["checkout", "", "", "created", "main.go line 339"]],
      to: [["accounting.order", "order_id", "Consumer.cs line 98"], ["accounting.orderitem", "order_id", "Consumer.cs line 110"], ["accounting.shipping", "order_id", "Consumer.cs line 127"]] },
    { field: "shipping_tracking_id",
      from: [["shipping", "POST /ship-order response", "tracking_id", "copied", "main.go line 385"]],
      to: [["accounting.shipping", "shipping_tracking_id", "Consumer.cs line 118"]] },
    { field: "shipping_address.street_address",
      from: [["checkout", "PlaceOrder request", "address.street_address", "copied", "main.go line 387"]],
      to: [["accounting.shipping", "street_address", "Consumer.cs line 122"]] },
    { field: "shipping_address.city",
      from: [["checkout", "PlaceOrder request", "address.city", "copied", "main.go line 387"]],
      to: [["accounting.shipping", "city", "Consumer.cs line 123"]] },
    { field: "shipping_address.state",
      from: [["checkout", "PlaceOrder request", "address.state", "copied", "main.go line 387"]],
      to: [["accounting.shipping", "state", "Consumer.cs line 124"]] },
    { field: "shipping_address.country",
      from: [["checkout", "PlaceOrder request", "address.country", "copied", "main.go line 387"]],
      to: [["accounting.shipping", "country", "Consumer.cs line 125"]] },
    { field: "shipping_address.zip_code",
      from: [["checkout", "PlaceOrder request", "address.zip_code", "copied", "main.go line 387"]],
      to: [["accounting.shipping", "zip_code", "Consumer.cs line 126"]] },
    { field: "shipping_cost.units",
      from: [["shipping", "POST /get-quote response", "cost_usd.units", "converted", "main.go line 386"]],
      to: [["accounting.shipping", "shipping_cost_units", "Consumer.cs line 120"]] },
    { field: "shipping_cost.nanos",
      from: [["shipping", "POST /get-quote response", "cost_usd.nanos", "converted", "main.go line 386"]],
      to: [["accounting.shipping", "shipping_cost_nanos", "Consumer.cs line 121"]] },
    { field: "shipping_cost.currency_code",
      from: [["checkout", "PlaceOrder request", "user_currency", "converted", "main.go line 386"]],
      to: [["accounting.shipping", "shipping_cost_currency_code", "Consumer.cs line 119"]] },
    { field: "items[].cost.units",
      from: [["product-catalog", "GetProduct response", "price_usd.units", "converted", "main.go line 556"]],
      to: [["accounting.orderitem", "item_cost_units", "Consumer.cs line 106"]] },
    { field: "items[].cost.nanos",
      from: [["product-catalog", "GetProduct response", "price_usd.nanos", "converted", "main.go line 556"]],
      to: [["accounting.orderitem", "item_cost_nanos", "Consumer.cs line 107"]] },
    { field: "items[].cost.currency_code",
      from: [["checkout", "PlaceOrder request", "user_currency", "converted", "main.go line 556"]],
      to: [["accounting.orderitem", "item_cost_currency_code", "Consumer.cs line 105"]] },
    { field: "items[].item.product_id",
      from: [["cart", "GetCart response", "items[].product_id", "copied", "main.go line 555"]],
      to: [["accounting.orderitem", "product_id", "Consumer.cs line 108"]] },
    { field: "items[].item.quantity",
      from: [["cart", "GetCart response", "items[].quantity", "copied", "main.go line 555"]],
      to: [["accounting.orderitem", "quantity", "Consumer.cs line 109"]] },
  ];

  /* Card fields checkout hands to payment: [field, source field, how, code line] */
  const CARD_FIELDS = [
    ["credit_card.credit_card_number", "credit_card.credit_card_number", "copied", "main.go line 583"],
    ["credit_card.credit_card_cvv", "credit_card.credit_card_cvv", "copied", "main.go line 583"],
    ["credit_card.credit_card_expiration_year", "credit_card.credit_card_expiration_year", "copied", "main.go line 583"],
    ["credit_card.credit_card_expiration_month", "credit_card.credit_card_expiration_month", "copied", "main.go line 583"],
  ];

  const TRACES = [
    { id: "order", ask: "Follow one order", path: ["frontend-proxy", "frontend", "checkout", "accounting"], tag: "orders topic",
      head: "The order’s record crosses three domains.",
      body: "The web shop takes the order, checkout publishes it to the orders topic, and accounting books it for the finance dashboard." },
    { id: "card", ask: "Where do card numbers stop?", path: ["frontend", "checkout", "payment"], tag: "stops here", tagAt: "payment",
      head: "Card numbers stop at payment.",
      body: "Checkout passes them to payment, which logs only the last four digits. The rule: they never reach the orders topic or the accounting tables." },
    { id: "change", ask: "What breaks if a field changes?" },
  ];

  /* Changes C10 to C13 in change-replay.json, with the result each one is expected to give. */
  const CHANGES = [
    { id: "C10", chip: "Rename a field", path: ["checkout", "accounting"], tag: "orders topic", gate: "block",
      head: "Three readers break, starting at accounting.",
      body: "Rename shipping_tracking_id and the usual schema check still passes, because the field keeps its number. The accounting service, its shipping table and the stg_shipping model still read the old name." },
    { id: "C11", chip: "Change a type", path: ["checkout", "accounting"], tag: "orders topic", gate: "block",
      head: "Eight readers break, up to the finance dashboard.",
      body: "Changing quantity from int32 to int64 reaches the accounting service, its orderitem table, five model columns and the finance orders dashboard." },
    { id: "C12", chip: "Drop a column", path: ["accounting"], tag: "one model affected", tagAt: "accounting", gate: "warn",
      head: "One reader is affected: the stg_shipping model.",
      body: "Drop state from the shipping table and this model loses it too, because it copies every column. Nothing further down uses it." },
    { id: "C13", chip: "Add a field", path: ["checkout"], tag: "nothing breaks", tagAt: "checkout", gate: "pass",
      head: "Nothing breaks.",
      body: "Adding an optional promo_code to the orders topic is safe, because existing readers don’t use it." },
  ];
  const GATES = { block: "Expected answer: stop the merge.", warn: "Expected answer: warn, but don’t stop the merge.", pass: "Expected answer: let it through." };

  /* [stage, input, expected output]. Stage 9 has no agreed output name yet. */
  const STAGES = [
    ["Repository discovery", "Repository, dependencies, build files", "RepositoryProfile"],
    ["Interface discovery", "OpenAPI, GraphQL, Avro, database schemas", "InterfaceCatalog"],
    ["Semantic extraction", "Source code, compiler information, execution plans", "LocalDataFlowGraph"],
    ["Transformation extraction", "Resolved expressions and control flow", "TransformationSpec"],
    ["Framework resolution", "Library versions, serializers, framework models", "ResolvedBoundarySpec"],
    ["Application packaging", "Local lineage, transformations, evidence", "ApplicationLineageManifest"],
    ["Cross-application stitching", "Independently published manifests and bindings", "BoundaryLink"],
    ["Runtime reconciliation", "Deployment events, traces, execution evidence", "LineageEvidence"],
    ["Graph materialization", "Resolved relationships and evidence", ""],
  ];

  /* What each stage finds, for the two services worked through so far. */
  const SAMPLE = {
    checkout: [
      "src/checkout, written in Go.",
      "pb/demo.proto defines the order request and the orders topic.",
      "main.go line 387: ShippingAddress: req.Address",
      "zip_code is copied unchanged. Item prices are converted to the shopper’s currency.",
      "main.go line 671 publishes to the Kafka topic orders, as protobuf.",
      "14 field links to the orders topic and 4 to payment.",
      "The orders topic joins checkout to accounting and fraud-detection.",
      "The 27 November run saw checkout publish to the orders topic.",
      "zip_code can be followed from the order form to the finance tables.",
    ],
    accounting: [
      "src/accounting, written in C#.",
      "pb/demo.proto for the topic, init.sql for the tables.",
      "Consumer.cs line 126: ZipCode = order.ShippingAddress.ZipCode",
      "zip_code is copied unchanged into its column.",
      "Entity Framework maps the C# classes to three accounting tables.",
      "17 field links into three accounting tables.",
      "The orders topic joins accounting back to checkout.",
      "The 27 November run saw all 17 columns written.",
      "zip_code carries on into the stg_shipping model.",
    ],
  };

  return { DOMAINS, LANG, CALLS, TOPIC, STORES, TOPIC_FIELDS, CARD_FIELDS, TRACES, CHANGES, GATES, STAGES, SAMPLE };
});
