# Purchases image review

Open a purchase, then **Product images → Review & create purchase images**. Existing garment references appear automatically; upload replacements only when necessary. Clothing uses five views: model front, detail, 45 degree, model back, product-only front. Accessories retain the earlier studio.

Choose an approved model and supporting outfit colours; unisex garments require the primary model gender. Create one set or queue the purchase together. This saves work for Codex: it does not invoke a paid image API or automatically wake a closed Codex session. The owner's existing Image Review worker combines website and purchase jobs, including verified raw references, approved model boards and styling rules.

Review the raw and AI together with zoom and previous/next controls. Comments belong to each view; revision retains uncommented views. An owner approves the finished images for the purchase. Image Review staff can review and queue without accessing financial or stock controls.

Approval returns five ordered images to the purchase and preserves previous image files. SEO approval and normal purchase posting remain separate. Posting creates a Shopify draft with the approved front linked to every size, gallery order and thumbnail metadata verified before stock setup. It does not activate the product. Changed references, garment facts or sizes invalidate stale approval.

Storage: purchase-image-review.json and linked image-review-files, plus the purchase's approved aiImages and imageReviewHistory. Back up these with the existing purchase store and procurement photos. Website review state remains separate.
