-- CreateTable
CREATE TABLE "pod" (
    "id" UUID NOT NULL DEFAULT gen_random_uuid(),
    "user" TEXT NOT NULL,

    CONSTRAINT "pod_pkey" PRIMARY KEY ("id")
);

-- CreateTable
CREATE TABLE "hb_module" (
    "id" UUID NOT NULL DEFAULT gen_random_uuid(),
    "time" TIMESTAMPTZ(6),
    "unit" TEXT,
    "user" TEXT,
    "deleted_at" TIMESTAMP(6),
    "created_date" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "update_date" TIMESTAMPTZ(6) NOT NULL DEFAULT CURRENT_TIMESTAMP,

    CONSTRAINT "hb_module_pkey" PRIMARY KEY ("id")
);
