# SPDX-License-Identifier: Apache-2.0
from temporalstore import Runtime, Service

app = Service("inventory")


@app.post("/reserve")
def handle(ctx, sku, request_id):
    ctx.authorize_tenant()
    with ctx.atomic(key=sku, dedup=request_id) as tx:
        tx.reserve(1)
        tx.emit("updated")
        return tx.receipt()


if __name__ == "__main__":
    with Runtime(app, ["acme", "orbit"], initial=10) as runtime:
        for tenant, request in [("acme", "a"), ("acme", "a"), ("acme", "b"), ("orbit", "a")]:
            print(tenant, request, runtime.call("/reserve", tenant, "sku-42", request))
        print("Events:", runtime.outbox)
