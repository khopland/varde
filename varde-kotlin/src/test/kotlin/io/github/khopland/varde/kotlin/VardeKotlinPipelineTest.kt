package io.github.khopland.varde.kotlin

import io.github.khopland.varde.Decision
import io.github.khopland.varde.extension.ClaimSender
import io.github.khopland.varde.jackson.JacksonPayloadCodecs
import java.util.concurrent.CopyOnWriteArrayList
import org.assertj.core.api.Assertions.assertThat
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.RegisterExtension
import tools.jackson.databind.json.JsonMapper

class VardeKotlinPipelineTest {

    data class Invoice(val customerId: String, val cents: Int)
    data class CustomerLookup(val namesById: Map<String, String>)
    data class AuditRecord(val key: String, val summary: String)

    class RecordingAuditSender(private val sent: MutableList<AuditRecord>) : ClaimSender<AuditRecord>() {
        override fun send(messages: List<AuditRecord>) {
            sent += messages
        }
    }

    private val mapper = JsonMapper.builder().findAndAddModules().build()

    private val invoicesTopic = topicRef<Invoice>("kt-invoices")
    private val receiptsTopic = topicRef<String>("kt-receipts")

    private val sentAudits = CopyOnWriteArrayList<AuditRecord>()
    private val committedSummaries = CopyOnWriteArrayList<String>()
    private val receipts = CopyOnWriteArrayList<String>()

    @JvmField
    @RegisterExtension
    val vardeExt = vardeExtension(manualProcessing = true) {
        codecs(JacksonPayloadCodecs(mapper))

        pipeline(invoicesTopic) {
            options {
                batchSize(20)
                concurrency(2)
            }
            context<RecordingAuditSender> { _, _ -> RecordingAuditSender(sentAudits) }

            skipIf("zero-amount", "empty invoice") { task, _ ->
                task.requirePayload().cents <= 0
            }

            prefetch("customers") { tasks, ctx ->
                val lookup = tasks.map { it.requirePayload().customerId }
                    .distinct()
                    .associateWith { id -> "Customer($id)" }
                ctx.register(CustomerLookup(lookup))
            }

            parallel(
                {
                    doEach("tag-tier") { task, ctx ->
                        val tier = if (task.requirePayload().cents >= 1000) "vip" else "std"
                        ctx.register(task, contextKey<String>("tier"), tier)
                    }
                },
                {
                    withEach("fraud-check") { task, _ ->
                        if (task.requirePayload().cents > 100_000) {
                            Decision.filtered("fraud")
                        } else {
                            Decision.success()
                        }
                    }
                },
            )

            sendAtEnd(RecordingAuditSender::class, "audit") { task, ctx ->
                val name = ctx.require<CustomerLookup>().namesById.getValue(task.requirePayload().customerId)
                val tier = ctx.require(task, contextKey<String>("tier"))
                AuditRecord(task.identifier(), "$name:$tier:${task.requirePayload().cents}")
            }

            sameKey(receiptsTopic, "emit-receipt") { task, ctx ->
                val name = ctx.require<CustomerLookup>().namesById.getValue(task.requirePayload().customerId)
                "$name:${task.requirePayload().cents}"
            }

            onCommit("record") { _, task, ctx ->
                val tier = ctx.require(task, contextKey<String>("tier"))
                committedSummaries += "${task.identifier()}:$tier"
            }
        }

        handler(topicHandler(receiptsTopic) { task ->
            receipts += "${task.identifier()}=${task.requirePayload()}"
            Decision.success()
        })
    }

    @Test
    fun `pipeline DSL runs prefetch, parallel branches, sendAtEnd, sameKey, and onCommit end to end`() {
        val varde = vardeExt.varde()
        val tester = vardeExt.tester()

        varde.push(invoicesTopic, "inv-1", Invoice("c-1", 500))
        varde.push(invoicesTopic, "inv-2", Invoice("c-2", 2500))
        varde.push(invoicesTopic, "inv-empty", Invoice("c-3", 0))
        varde.push(invoicesTopic, "inv-fraud", Invoice("c-4", 500_000))

        tester.drain(invoicesTopic)
        tester.drain(receiptsTopic)

        tester.assertSucceeded(invoicesTopic, "inv-1")
        tester.assertSucceeded(invoicesTopic, "inv-2")
        tester.assertFiltered(invoicesTopic, "inv-empty", "empty invoice")
        tester.assertFiltered(invoicesTopic, "inv-fraud", "fraud")

        assertThat(committedSummaries).containsExactlyInAnyOrder("inv-1:std", "inv-2:vip")
        assertThat(sentAudits).containsExactlyInAnyOrder(
            AuditRecord("inv-1", "Customer(c-1):std:500"),
            AuditRecord("inv-2", "Customer(c-2):vip:2500"),
        )
        assertThat(receipts).containsExactlyInAnyOrder(
            "inv-1=Customer(c-1):500",
            "inv-2=Customer(c-2):2500",
        )
    }

    @Test
    fun `standalone pipeline DSL with parallel block runs DB-free`() {
        val scores = CopyOnWriteArrayList<String>()
        val pipe = pipeline<String> {
            prefetch("prefix") { _, ctx ->
                ctx.register("PRE")
            }
            parallel {
                branch {
                    doEach("left") { task, ctx ->
                        val prefix = ctx.require<String>()
                        scores += "L:$prefix:${task.requirePayload()}"
                    }
                }
                branch {
                    doEach("right") { task, ctx ->
                        assertThat(ctx.probe<Int>()).isNull()
                        scores += "R:${task.requirePayload()}"
                    }
                }
            }
        }

        val t1 = testTask("k-1", "alpha")
        val decisions = pipe.handle(listOf(t1))

        assertThat(decisions).containsEntry(t1.id(), Decision.success())
        assertThat(scores).containsExactlyInAnyOrder("L:PRE:alpha", "R:alpha")
    }
}
