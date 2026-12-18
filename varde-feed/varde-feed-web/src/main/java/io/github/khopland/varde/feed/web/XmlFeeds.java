package io.github.khopland.varde.feed.web;

import java.io.ByteArrayInputStream;
import java.io.StringWriter;
import java.net.URI;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;

import javax.xml.XMLConstants;
import javax.xml.parsers.DocumentBuilder;
import javax.xml.parsers.DocumentBuilderFactory;
import javax.xml.parsers.ParserConfigurationException;
import javax.xml.transform.OutputKeys;
import javax.xml.transform.Transformer;
import javax.xml.transform.TransformerConfigurationException;
import javax.xml.transform.TransformerException;
import javax.xml.transform.TransformerFactory;
import javax.xml.transform.dom.DOMSource;
import javax.xml.transform.stream.StreamResult;

import org.jspecify.annotations.Nullable;
import org.w3c.dom.Document;
import org.w3c.dom.Element;
import org.w3c.dom.Node;
import org.xml.sax.ErrorHandler;
import org.xml.sax.InputSource;
import org.xml.sax.SAXParseException;

/**
 * Atom (RFC 4287), RSS 2.0 and RSS 1.0 documents. Parsed with external entities and DTDs off, so
 * a document can't make the parser read files or other addresses.
 */
final class XmlFeeds {

    static final String ATOM = "http://www.w3.org/2005/Atom";
    private static final String RDF = "http://www.w3.org/1999/02/22-rdf-syntax-ns#";
    private static final String CONTENT = "http://purl.org/rss/1.0/modules/content/";
    private static final String DUBLIN_CORE = "http://purl.org/dc/elements/1.1/";

    private static final ThreadLocal<DocumentBuilder> BUILDER = ThreadLocal.withInitial(XmlFeeds::newBuilder);
    private static final ThreadLocal<Transformer> WRITER = ThreadLocal.withInitial(XmlFeeds::newWriter);

    private XmlFeeds() {
    }

    static FeedDocument parse(byte[] body, URI address) throws Exception {
        DocumentBuilder builder = BUILDER.get();
        builder.reset();
        Document document = builder.parse(new InputSource(new ByteArrayInputStream(body)));
        Element root = document.getDocumentElement();
        String name = root.getLocalName();
        if (ATOM.equals(root.getNamespaceURI()) && "feed".equals(name)) {
            return atom(root, address);
        }
        if ("rss".equals(name)) {
            Element channel = child(root, null, "channel");
            if (channel == null) {
                throw new IllegalStateException(address + " is an RSS document without a channel");
            }
            return rss(channel, channel, address);
        }
        if (RDF.equals(root.getNamespaceURI()) && "RDF".equals(name)) {
            return rss(root, child(root, null, "channel"), address);
        }
        throw new IllegalStateException(address + " isn't an Atom, RSS or JSON Feed document: its root element is " + root.getTagName());
    }

    static ArchiveDocument parseArchiveAtom(byte[] body, URI address) throws Exception {
        DocumentBuilder builder = BUILDER.get();
        builder.reset();
        Document document = builder.parse(new InputSource(new ByteArrayInputStream(body)));
        Element root = document.getDocumentElement();
        if (!ATOM.equals(root.getNamespaceURI()) || !"feed".equals(root.getLocalName())) {
            throw new IllegalStateException(address + " isn't an Atom document: its root element is " + root.getTagName());
        }
        Instant feedUpdated = FeedDates.parse(text(root, ATOM, "updated"));
        Instant fallbackTime = feedUpdated != null ? feedUpdated : Instant.EPOCH;
        List<FeedItem> items = new ArrayList<>();
        for (Element entry : children(root, ATOM, "entry")) {
            Instant updated = FeedDates.parse(text(entry, ATOM, "updated"));
            Instant published = FeedDates.parse(text(entry, ATOM, "published"));
            String link = FeedDocument.resolve(address, alternate(entry));
            String id = FeedDocument.blankToNull(text(entry, ATOM, "id"));
            String title = text(entry, ATOM, "title");
            String summary = text(entry, ATOM, "summary");
            String content = text(entry, ATOM, "content");
            if (id == null) {
                id = link != null ? link : FeedDocument.hashId(title, summary, content);
            }
            Instant time = updated != null ? updated : (published != null ? published : fallbackTime);
            items.add(FeedItem.builder(id, time).published(published).title(title).link(link).summary(summary).content(content)
                .raw(write(entry)).build());
        }
        URI self = null;
        URI prevArchive = null;
        URI nextArchive = null;
        URI current = null;
        URI first = null;
        URI last = null;
        URI next = null;
        URI previous = null;
        for (Element linkEl : children(root, ATOM, "link")) {
            String rel = linkEl.getAttribute("rel");
            URI href = FeedDocument.older(address, linkEl.getAttribute("href"));
            if (href == null) {
                continue;
            }
            switch (rel) {
                case "self" -> { if (self == null) self = href; }
                case "prev-archive" -> { if (prevArchive == null) prevArchive = href; }
                case "next-archive" -> { if (nextArchive == null) nextArchive = href; }
                case "current" -> { if (current == null) current = href; }
                case "first" -> { if (first == null) first = href; }
                case "last" -> { if (last == null) last = href; }
                case "next" -> { if (next == null) next = href; }
                case "previous", "prev" -> { if (previous == null) previous = href; }
                default -> {}
            }
        }
        return new ArchiveDocument(
            items,
            address,
            self != null ? self : address,
            prevArchive != null ? prevArchive : next,
            nextArchive != null ? nextArchive : previous,
            current,
            first,
            last
        );
    }

    record ArchiveDocument(
        List<FeedItem> items,
        URI address,
        URI self,
        @Nullable URI prevArchive,
        @Nullable URI nextArchive,
        @Nullable URI current,
        @Nullable URI first,
        @Nullable URI last
    ) {
        ArchiveDocument {
            items = List.copyOf(items);
        }
    }

    private static FeedDocument atom(Element feed, URI address) throws TransformerException {
        List<FeedItem> items = new ArrayList<>();
        List<String> undated = new ArrayList<>();
        for (Element entry : children(feed, ATOM, "entry")) {
            Instant updated = FeedDates.parse(text(entry, ATOM, "updated"));
            Instant published = FeedDates.parse(text(entry, ATOM, "published"));
            String link = FeedDocument.resolve(address, alternate(entry));
            String id = FeedDocument.blankToNull(text(entry, ATOM, "id"));
            String title = text(entry, ATOM, "title");
            String summary = text(entry, ATOM, "summary");
            String content = text(entry, ATOM, "content");
            if (id == null) {
                id = link != null ? link : FeedDocument.hashId(title, summary, content);
            }
            Instant time = updated != null ? updated : published;
            if (time == null) {
                undated.add(id);
                continue;
            }
            items.add(FeedItem.builder(id, time).published(published).title(title).link(link).summary(summary).content(content)
                .raw(write(entry)).build());
        }
        return new FeedDocument(items, undated, address, older(feed, address));
    }

    private static FeedDocument rss(Element itemsParent, @Nullable Element channel, URI address) throws TransformerException {
        List<FeedItem> items = new ArrayList<>();
        List<String> undated = new ArrayList<>();
        for (Element item : children(itemsParent, null, "item")) {
            String link = FeedDocument.resolve(address, text(item, null, "link"));
            String title = text(item, null, "title");
            String summary = text(item, null, "description");
            String content = text(item, CONTENT, "encoded");
            String id = FeedDocument.blankToNull(text(item, null, "guid"));
            if (id == null) {
                id = FeedDocument.blankToNull(item.getAttributeNS(RDF, "about"));
            }
            if (id == null) {
                id = link != null ? link : FeedDocument.hashId(title, summary, content);
            }
            Instant published = FeedDates.parse(text(item, null, "pubDate"));
            Instant time = published != null ? published : FeedDates.parse(text(item, DUBLIN_CORE, "date"));
            Instant updated = FeedDates.parse(text(item, ATOM, "updated"));
            if (updated != null && (time == null || updated.isAfter(time))) {
                time = updated;
            }
            if (time == null) {
                undated.add(id);
                continue;
            }
            items.add(FeedItem.builder(id, time).published(published).title(title).link(link).summary(summary).content(content)
                .raw(write(item)).build());
        }
        return new FeedDocument(items, undated, address, channel == null ? null : older(channel, address));
    }

    /** RFC 5005: a paged feed's {@code next} page, or an archived feed's {@code prev-archive}. */
    private static @Nullable URI older(Element parent, URI address) {
        String next = null;
        String archive = null;
        for (Element link : children(parent, ATOM, "link")) {
            String rel = link.getAttribute("rel");
            if ("next".equals(rel) && next == null) {
                next = link.getAttribute("href");
            } else if ("prev-archive".equals(rel) && archive == null) {
                archive = link.getAttribute("href");
            }
        }
        return FeedDocument.older(address, next != null ? next : archive);
    }

    private static @Nullable String alternate(Element entry) {
        for (Element link : children(entry, ATOM, "link")) {
            String rel = link.getAttribute("rel");
            if (rel.isEmpty() || "alternate".equals(rel)) {
                return link.getAttribute("href");
            }
        }
        return null;
    }

    /** The child elements with this name; any namespace's, or none's, if {@code namespace} is null. */
    private static List<Element> children(Element parent, @Nullable String namespace, String name) {
        List<Element> found = new ArrayList<>();
        for (Node node = parent.getFirstChild(); node != null; node = node.getNextSibling()) {
            if (node instanceof Element element && name.equals(element.getLocalName())
                && (namespace == null ? isPlain(element) : namespace.equals(element.getNamespaceURI()))) {
                found.add(element);
            }
        }
        return found;
    }

    /** An element of RSS itself: no namespace (RSS 2.0) or RSS 1.0's, not an extension's. */
    private static boolean isPlain(Element element) {
        String namespace = element.getNamespaceURI();
        return namespace == null || namespace.isEmpty() || namespace.equals("http://purl.org/rss/1.0/")
            || namespace.equals("http://my.netscape.com/rdf/simple/0.9/");
    }

    private static @Nullable Element child(Element parent, @Nullable String namespace, String name) {
        List<Element> found = children(parent, namespace, name);
        return found.isEmpty() ? null : found.getFirst();
    }

    private static @Nullable String text(Element parent, @Nullable String namespace, String name) {
        Element child = child(parent, namespace, name);
        return child == null ? null : FeedDocument.blankToNull(child.getTextContent());
    }

    private static String write(Element element) throws TransformerException {
        StringWriter out = new StringWriter();
        WRITER.get().transform(new DOMSource(element), new StreamResult(out));
        return out.toString();
    }

    private static DocumentBuilder newBuilder() {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setExpandEntityReferences(false);
        factory.setXIncludeAware(false);
        try {
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
            factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
            factory.setFeature("http://apache.org/xml/features/nonvalidating/load-external-dtd", false);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_SCHEMA, "");
            DocumentBuilder builder = factory.newDocumentBuilder();
            // Errors are thrown, not printed to stderr as well.
            builder.setErrorHandler(new ErrorHandler() {
                @Override
                public void warning(SAXParseException exception) {
                }

                @Override
                public void error(SAXParseException exception) throws SAXParseException {
                    throw exception;
                }

                @Override
                public void fatalError(SAXParseException exception) throws SAXParseException {
                    throw exception;
                }
            });
            return builder;
        } catch (ParserConfigurationException e) {
            throw new IllegalStateException("The JDK's XML parser can't be made safe for feeds", e);
        }
    }

    private static Transformer newWriter() {
        TransformerFactory factory = TransformerFactory.newInstance();
        try {
            factory.setFeature(XMLConstants.FEATURE_SECURE_PROCESSING, true);
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_DTD, "");
            factory.setAttribute(XMLConstants.ACCESS_EXTERNAL_STYLESHEET, "");
            Transformer transformer = factory.newTransformer();
            transformer.setOutputProperty(OutputKeys.OMIT_XML_DECLARATION, "yes");
            return transformer;
        } catch (TransformerConfigurationException e) {
            throw new IllegalStateException("The JDK can't write XML", e);
        }
    }
}
